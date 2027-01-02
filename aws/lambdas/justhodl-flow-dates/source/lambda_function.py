"""justhodl-flow-dates - who has to trade on the coming quarter-end, month-ends and expiries, how much, and what happened
around the same dates since 1996.

Khalid, Dec 24 2026: "The other thing you should pay great attention to and add a specific engine for it is end of quarter
balancing anf buying and selling and huge options expiration dates".

What it reads: index levels and yields (Yahoo, FRED), the Fed's books of pension plans (FRED), Kenneth French's portfolios of
stocks as they were listed at the time, the JPMorgan hedged funds' own filings at the SEC, and the option chains the
volatility engine stores each day. Each input keeps a private copy, so a source that does not answer costs a day, not a page.
What it writes: data/flow-dates.json and data/flow-dates/history.json. It logs one graded signal, only on the day the month's
gap is final and only when that gap is large enough for the rule that held in both halves of the record.
The dates come from aws/shared/flow_calendar, which every engine that needs an expiry or a quarter-end should use."""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
import gzip
import io
import json
import os
import re
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

import fd_build as Q
import fd_core as C
import fd_french as K
import fd_size as Z
import fd_test as T
import flow_calendar as D

ENGINE, VERSION = "justhodl-flow-dates", "1.0.3"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC, HIST = "data/flow-dates.json", "data/flow-dates/history.json"
BANK = "flow-dates-bank/v1/"                                      # outside data/, so no stranger can read the downloads
CHAINS = "gamma-vol-bank/chains/"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36", "Accept-Encoding": "gzip"}
SEC = {"User-Agent": "JustHodl.ai research engine (personal use)", "Accept-Encoding": "gzip"}
FRED = "https://api.stlouisfed.org/fred/series/observations?file_type=json&series_id=%s&observation_start=1985-01-01&api_key=%s"
YAHOO = "https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=473385600&period2=%d&interval=1d"
FRENCH = "https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/%s_Daily_CSV.zip"
EDGAR = "https://www.sec.gov/cgi-bin/browse-edgar?action=getcompany&CIK=%s&type=NPORT-P&dateb=&owner=include&count=40&output=atom"
FILING = "https://www.sec.gov/Archives/edgar/data/%s/%s/primary_doc.xml"
INDEXES = ("^GSPC", "^SP500TR", "^NDX", "^RUT", "^TNX")
RATES = ("DGS10", "SOFR", "DFF", "IORB", "RRPONTSYD")
FUNDS = {"S000043249": 1217286, "S000070948": 1659326, "S000070949": 1659326}
BOOKS = {"mom": "10_Portfolios_Prior_12_2", "size": "Portfolios_Formed_on_ME", "lt": "10_Portfolios_Prior_60_13"}
MARKETS = ("SPX", "SPY", "NDX", "QQQ", "IWM")


def client():
    import boto3
    return boto3.client("s3")


def get_json(s3, key):
    try:
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    except Exception:  # noqa: BLE001
        return None


def put_json(s3, key, doc, encoded=True, age=600):
    b = gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), 6)
    kw = {"ContentType": "application/json" if encoded else "application/gzip", "CacheControl": "max-age=%d" % age}
    if encoded:
        kw["ContentEncoding"] = "gzip"
    s3.put_object(Bucket=BUCKET, Key=key, Body=b, **kw)
    return len(b)


def http(url, timeout=60, tries=3, headers=None):
    err = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers or UA), timeout=timeout) as r:
                b = r.read()
                return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except urllib.error.HTTPError as ex:
            err = RuntimeError("HTTP %d" % ex.code)                # the address may hold a key: never in a message
            if ex.code in (400, 401, 403, 404):
                break
        except Exception as ex:  # noqa: BLE001
            err = RuntimeError(type(ex).__name__)
        time.sleep(2 * (k + 1))
    raise err


# ------------------------------------------------------------------------------------------------ sources
def fred(sid, key):
    o = json.loads(http(FRED % (sid, key)))["observations"]
    return [[x["date"], float(x["value"])] for x in o if x["value"] not in (".", "")]


def yahoo(sym):
    x = json.loads(http(YAHOO % (urllib.parse.quote(sym), time.time() + 86400)))["chart"]["result"][0]
    off, c = x["meta"].get("gmtoffset") or 0, x["indicators"]["quote"][0]["close"]
    rows = {}
    for t, p in zip(x["timestamp"], c):
        if p:
            rows[datetime.fromtimestamp(t + off, timezone.utc).date().isoformat()] = round(p, 4)
    return [[d, rows[d]] for d in sorted(rows)]


def french(name):
    z = zipfile.ZipFile(io.BytesIO(http(FRENCH % name, timeout=90)))
    head, rows = K.read(z.read(z.namelist()[0]).decode("latin-1"))
    col = lambda *n: next(head.index(x) for x in n if x in head)  # noqa: E731
    want = {"TINY": col("Lo 10")} if name == BOOKS["size"] else {"LOSERS5": col("Lo PRIOR", "Lo 10")} if name == BOOKS["lt"] else {"LOSERS": col("Lo PRIOR", "Lo 10"), "WINNERS": col("Hi PRIOR", "Hi 10")}
    rows = {d: v for d, v in rows.items() if d >= "1985"}
    return {k: [[d, round(v, 5)] for d, v in K.level(rows, c)] for k, c in want.items()}


def tag(name, text):
    m = re.search(r"<%s>([^<]*)</%s>" % (name, name), text)
    return m.group(1) if m else None


def filings(known):
    """the funds' monthly filings, new ones only; the SEC shows the three option legs with strike, size and last day"""
    have = {f["acc"]: f for f in known or []}
    for series, cik in FUNDS.items():
        atom = http(EDGAR % series, headers=SEC).decode("utf-8", "replace")
        for acc, filed in zip(re.findall(r"<accession-number>([\d-]+)</accession-number>", atom), re.findall(r"<filing-date>([\d-]+)</filing-date>", atom)):
            if acc in have:
                continue
            time.sleep(0.2)                                       # the SEC asks for at most ten requests a second
            x = http(FILING % (cik, acc.replace("-", "")), headers=SEC).decode("utf-8", "replace")
            opts = []
            for b in re.findall(r"<invstOrSec>.*?</invstOrSec>", x, re.S):
                if "optionSwaptionWarrantDeriv" in b:
                    opts.append([tag(t, b) for t in ("name", "balance", "valUSD", "putOrCall", "writtenOrPur", "shareNo", "exercisePrice", "expDt")])
            have[acc] = {"series": series, "name": tag("seriesName", x), "acc": acc, "filed": filed, "period": tag("repPdDate", x), "net": tag("netAssets", x), "opts": opts}
    return sorted(have.values(), key=lambda f: (f["series"], f["period"] or ""))


class Inputs:
    def __init__(self, s3, now):
        self.s3, self.now, self.notes = s3, now, {}

    def kept(self, name, make, days=0, pass_old=False):
        key = BANK + name + ".json.gz"
        old = get_json(self.s3, key) or {}
        if old.get("v") and days and old.get("on", "") > (self.now - timedelta(days=days)).date().isoformat():
            return old["v"]
        try:
            v = make(old.get("v")) if pass_old else make()
            if not v:
                raise ValueError("empty answer")
            put_json(self.s3, key, {"on": self.now.date().isoformat(), "v": v}, encoded=False)
            return v
        except Exception as ex:  # noqa: BLE001
            self.notes[name] = "not read today (%s)%s" % (str(ex)[:80], ", copy of %s used" % old["on"] if old.get("v") else "")
            return old.get("v")

    def load(self):
        from managed_secret import managed_secret
        key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
        with ThreadPoolExecutor(6) as pool:
            jobs = {i: pool.submit(self.kept, "yahoo-" + i.strip("^"), lambda i=i: yahoo(i)) for i in INDEXES}
            jobs.update({i: pool.submit(self.kept, "fred-" + i, lambda i=i: fred(i, key), 0 if i in RATES else 5) for i in RATES + Z.FED})
            jobs.update({i: pool.submit(self.kept, "french-" + i, lambda n=n: french(n), 20) for i, n in BOOKS.items()})
            jobs["filings"] = pool.submit(self.kept, "filings", filings, 6, True)
            return {k: j.result() for k, j in jobs.items()}

    def chains(self):
        """the newest stored option chain of each market"""
        days = sorted({p["Prefix"].split("/")[-2] for p in self.s3.list_objects_v2(Bucket=BUCKET, Prefix=CHAINS, Delimiter="/", MaxKeys=1000).get("CommonPrefixes") or []})
        out = {}
        for u in MARKETS:
            for day in reversed(days[-6:]):
                d = get_json(self.s3, CHAINS + "%s/%s.json.gz" % (day, u))
                if d and d.get("spot") and d.get("expiries"):
                    iso = lambda e: datetime.fromtimestamp(int(e), timezone.utc).date().isoformat() if isinstance(e, (int, float)) else str(e)[:10]  # noqa: E731
                    out[u] = {"day": day, "spot": float(d["spot"]), "exp": [(iso(e), rows) for e, rows in d["expiries"]]}
                    break
        return out


# ------------------------------------------------------------------------------------------------ the run
def lines(raw):
    """S&P 500 with dividends, its price, Treasuries, and the others, all on the S&P 500's own sessions"""
    px = raw["^GSPC"]
    today = datetime.now(timezone.utc)
    # a bar of a session still running is not a close: 21:10 UTC is after the close in summer and winter time
    if px and px[-1][0] == today.date().isoformat() and (today.hour, today.minute) < (21, 10):
        px = px[:-1]
    days = [d for d, _ in px]
    tr = dict(map(tuple, raw["^SP500TR"] or []))
    P = C.Line(px, days)
    if tr:
        f0 = min(tr)
        k = tr[f0] / dict(map(tuple, px))[f0]
        last = max(d for d in tr if d <= days[-1])
        k2 = tr[last] / dict(map(tuple, px))[last]
        S = C.Line([(d, tr.get(d) or (v * k if d < f0 else v * k2 if d > last else None)) for d, v in px], days)
    else:
        S = P
    y, tn = dict(map(tuple, raw["DGS10"])), dict(map(tuple, raw["^TNX"] or []))
    both = sorted(set(y) & set(tn))
    if both:                                                      # the Treasury's own yield comes a day later: the market's fills the newest sessions
        off, last = y[both[-1]] - tn[both[-1]], max(y)
        y.update({d: v + off for d, v in tn.items() if d > last and d <= days[-1]})
    B = C.Line(C.bond_line(sorted(y.items()), days).items(), days)
    extra = [("NDX", "Nasdaq 100", C.Line(raw["^NDX"] or [], days)), ("RUT", "Russell 2000", C.Line(raw["^RUT"] or [], days)), ("UST", "10-year Treasuries", B)]
    names = {"LOSERS": "Last year's biggest losers", "WINNERS": "Last year's biggest winners", "TINY": "Smallest tenth of companies", "LOSERS5": "Stocks that fell most over five years"}
    for b in BOOKS:
        for k, rows in (raw.get(b) or {}).items():
            extra.append((k, names[k], C.Line(rows, days)))
    return days, S, P, B, extra, y


def collar(raw, chains, P, today):
    """past quarter-end hedges from the fund's filings; the one running now from the filing if it is out, else from open interest"""
    rows = Z.funds_collar(raw.get("filings") or [])
    main = [x for x in rows if x["series"] == "S000043249"]
    out = T.collar_history(main, P)
    q = D.quarter_end(today)
    start = P.pos.get(D.prior_quarter_end(q).isoformat())
    now = next((dict(x, source="the fund's own filing") for x in main if x["expires"] == q.isoformat()), None)
    if not now and start is not None and chains.get("SPX"):
        x = Z.collar_strikes(dict(chains["SPX"]["exp"]).get(q.isoformat()) or [], P.v[start])
        if x:
            now = {"expires": q.isoformat(), "put": x["put"], "low_put": x["low_put"], "call": x["call"], "contracts": x["contracts"] if x["confirmed"] else None, "confirmed": x["confirmed"], "source": "the fund's own steady rule and the open contracts; its filing comes about two months after the quarter", "reported": Q.REPORTED.get(q.isoformat())}
    if now:
        s = P.v[-1]
        now.update(spot=C.r(s, 0), to_put=C.r(100 * (now["put"] / s - 1), 1), to_call=C.r(100 * (now["call"] / s - 1), 1) if now.get("call") else None)
        now.pop("series", None)
    out["now"] = now
    out["others"] = [{k: x[k] for k in ("fund", "expires", "put", "low_put", "call", "contracts")} for x in rows if x["series"] != "S000043249" and x["expires"] >= today.isoformat()]
    a = P.pos.get("2019-06-28") or 0
    out["spx"] = [[P.days[i], C.r(P.v[i], 0)] for i in range(a, len(P.days)) if (len(P.days) - 1 - i) % 5 == 0]
    return out


def run(event, now, s3=None):
    t0, s3 = time.time(), s3 or client()
    inp = Inputs(s3, now)
    raw = inp.load()
    if not raw.get("^GSPC") or not raw.get("DGS10"):
        raise RuntimeError("no S&P 500 or no Treasury yields; the last page stays")
    days, S, P, B, extra, yields = lines(raw)
    today = date.fromisoformat(days[-1])
    ahead = now.date() if now.date() > today else today
    rec = Q.record(S, B, P, extra)
    rd = Q.reading(S, B, rec["fit"], rec["doc"]["gap"]["early"], days[-1])
    F = {i: dict(map(tuple, raw.get(i) or [])) for i in Z.FED}
    books = Z.plan_books(F)
    end = lambda q: D.month_end(int(q[:4]), int(q[5:7]) + 2).isoformat()  # noqa: E731
    both = lambda a, b: None if a not in S.pos or b not in S.pos else (S.ret(S.pos[a], S.pos[b]), B.ret(S.pos[a], S.pos[b]))  # noqa: E731
    plans = Z.plan_history(books, both, end)
    share, share_old = Z.traded_share(plans), Z.traded_share([h for h in plans if h["d"] < "2011"], "1996")
    quarter = rd.get("quarter")
    hold = Q.holders(rd, books, share, quarter)
    if quarter:
        quarter.pop("s"), quarter.pop("b")
    chains = inp.chains()
    exps, whole = Q.expiries(chains, ahead)
    for e in exps:
        e["words"] = Q.expiry_words(e)
    gz = get_json(s3, "data/dix-history.json") or {}
    gex = [(d, g) for d, g in zip(gz.get("dates") or [], gz.get("gex_billions") or []) if g is not None]
    dealer = get_json(s3, "data/dealer-gamma.json") or {}
    dg = next((x for x in dealer.get("underlyings") or [] if x.get("key") == "SP500"), {})
    gx = dg.get("gex") or {}
    doc_rec = rec["doc"]
    doc_rec["gamma_weeks"] = T.gamma_expiry(P, gex, T.dates_index(days, "opex"))
    evs = Q.events(ahead, rd, hold, exps, doc_rec, Q.OUTSIDE)
    says, history = Q.lean_words(rd, doc_rec["gap"]["late"], doc_rec["gap"]["early"])
    sofr, dff = dict(map(tuple, raw.get("SOFR") or [])), dict(map(tuple, raw.get("DFF") or []))
    fund = T.funding(sofr, dff, days)
    big = [e["date"] for e in sorted(exps, key=lambda e: -e["total_bn"])[:6]] + [e["date"] for e in exps[:3]]
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), "as_of": days[-1],
        "now": {"title": Q.headline(rd, exps), "says": says, "history": history, "action": Q.action(rd), "reading": rd, "holders": hold,
                "outside": [o for o in Q.OUTSIDE if o["for"] == rd["date"]]},
        "events": evs,
        "expiries": {"rows": exps, "whole": whole, "chains_of": max((c["day"] for c in chains.values()), default=None), "spot": {u: C.r(c["spot"], 2) for u, c in chains.items()},
                     "maps": {d: Q.strike_map(chains, d, ahead) for d in sorted(set(big)) if chains.get("SPX")},
                     "dealers": {"net_bn": C.r(gx.get("net", 0) / 1e9, 1), "flip": gx.get("flip"), "call_wall": gx.get("call_wall"), "put_wall": gx.get("put_wall"), "of": dealer.get("as_of")} if gx else None},
        "pensions": {"rows": [[h["d"], C.r(h["full"], 0), C.r(h["did"], 0), C.r(h["full"] * share["share"], 0), C.r(100 * h["full"] / h["money"], 2), C.r(100 * h["did"] / h["money"], 2)] for h in plans if h["d"] >= "1996"],
                     "share": {k: C.r(v, 4) if isinstance(v, float) else v for k, v in share.items()}, "share_1996_2010": share_old and {k: C.r(v, 4) if isinstance(v, float) else v for k, v in share_old.items()}},
        "collar": collar(raw, chains, P, ahead),
        "funding": {"rows": [[x["d"], x["bp"], 2 if x["y"] else 1 if x["q"] else 0] for x in fund], "last": [x for x in fund if x["q"]][-8:],
                    "sofr": raw["SOFR"][-1] if raw.get("SOFR") else None, "iorb": raw["IORB"][-1] if raw.get("IORB") else None, "rrp_bn": raw["RRPONTSYD"][-1] if raw.get("RRPONTSYD") else None},
        "record": doc_rec, "unknown": Q.UNKNOWN, "notes": inp.notes,
        "sources": ["Yahoo Finance (index levels, option chains)", "FRED: Treasury yields, overnight rates, the Fed's Financial Accounts", "Kenneth French Data Library", "SEC EDGAR (JPMorgan Hedged Equity funds)", "SqueezeMetrics (dealer gamma since 2011)", "ICI and Sway Research (fund totals)"]}
    hist = get_json(s3, HIST) or {"rows": []}
    row = {"d": days[-1], "for": rd["date"], "gap": rd["gap"], "side": rd["side"], "pension_usual_bn": hold[0]["usual"], "pension_full_bn": hold[0]["high"] if (hold[0]["high"] or 0) > 0 else hold[0]["low"],
           "next_expiry": exps[0]["date"] if exps else None, "next_expiry_bn": exps[0]["total_bn"] if exps else None, "all_options_bn": whole["all_bn"]}
    hist["rows"] = [x for x in hist["rows"] if x["d"] != row["d"]] + [row]
    doc["year_ago"] = next((x for x in reversed(hist["rows"]) if x["d"] <= (today - timedelta(days=360)).isoformat()), None)
    size = put_json(s3, DOC, doc)
    put_json(s3, HIST, hist)
    signal = grade(rd, P, now) if not (event or {}).get("no_signal") else None
    return {"ok": True, "as_of": days[-1], "title": doc["now"]["title"], "reading": rd, "events": len(evs), "expiries": [(e["date"], e["total_bn"], e["delta_bn"], e["financing_bn"], e["gamma_share"]) for e in exps],
            "collar": doc["collar"]["now"], "share": share, "strict": doc_rec["strict"]["verdict"], "signal": signal, "notes": inp.notes, "bytes": size, "seconds": round(time.time() - t0, 1)}


def grade(rd, P, now):
    """one graded call a month: the S&P 500 against 7-10 year Treasuries over the last five sessions, only when the gap is final today and large"""
    if rd["through"] != rd["read_on"] or rd["side"] == "middle" or P.days[-1] != rd["read_on"]:
        return None
    try:
        import boto3
        from signals_emit import log_signal
        table = boto3.resource("dynamodb", region_name="us-east-1").Table("justhodl-signals")
        span = (date.fromisoformat(rd["date"]) - now.date()).days
        return log_signal(table, "month_end_rebalance", "SPY", "OUTPERFORM" if rd["side"] == "lagged" else "UNDERPERFORM", [max(5, span)], spy(), confidence=0.6,
                          rationale="Stocks %s Treasuries by %.1f points this month; funds with a fixed mix trade back in the last five sessions" % ("lagged" if rd["side"] == "lagged" else "beat", abs(rd["gap"])),
                          metadata={"engine": ENGINE, "gap_pts": rd["gap"], "month_end": rd["date"]}, benchmark="IEF", signal_value="%.2f" % rd["gap"])
    except Exception as ex:  # noqa: BLE001
        return "not logged: %s" % str(ex)[:80]


def spy():
    return yahoo("SPY")[-1][1]


def lambda_handler(event, context):
    try:
        out = run(event, datetime.now(timezone.utc))
    except Exception:
        print(traceback.format_exc()[-1500:])
        raise
    print(json.dumps(out, default=str)[:6000])
    return out
