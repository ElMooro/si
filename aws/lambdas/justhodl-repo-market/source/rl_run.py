"""Reads what the repo picture page needs and writes data/repo-lab.json and data/repo-lab/history.json.

Khalid, 2026-12-24 14:44 UTC, after asking the same of the Treasury auctions engine: "Same for Repo engine enhance it and add
as many visuals as needed".

It reuses what the system already holds: the repo board's series (data/repo-history/, justhodl-repo), the New York Fed's banked
operations and securities loans, and the clearing house's file kept by justhodl-treasury-buyers. Only a handful of requests go
out: the newest operations, a few FRED series, the Bank of Canada, the S&P 500. Slow series keep a private copy and are asked
again after a week; a source that does not answer costs a note, never the page."""
import csv
import gzip
import io
import json
import re
import time
import urllib.error
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

import rl_build as Q
import rl_core as C

DOC, HIST = "data/repo-lab.json", "data/repo-lab/history.json"
KEEP = "repo-lab-bank/v1/"                                         # outside data/: working copies, not a publication
NYF = "https://markets.newyorkfed.org/api"
FRED = "https://api.stlouisfed.org/fred/series/observations?file_type=json&series_id=%s&api_key=%s"
YAHOO = "https://query1.finance.yahoo.com/v8/finance/chart/%%5EGSPC?period1=473385600&period2=%d&interval=1d"
BOC = "https://www.bankofcanada.ca/valet/observations/%s/json?start_date=1997-01-01"
BOE = "https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp?csv.x=yes&Datefrom=01/Jan/1996&Dateto=now&SeriesCodes=%s&CSVF=TN&UsingCodes=Y&VPD=Y&VFD=N"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36", "Accept-Encoding": "gzip"}
CLASSES = ("us-treasuries-excluding-strips", "agency-mbs", "corporates-investment-grade", "corporates-non-investment-grade", "equities")
BOARD = ("GC_SURVEY D_REPO_TARGET D_SOFR_TAIL D_SOFR_ADMIN D_GCF_TRI D_EFFR_TARGET NYPD-PD_AFtD_T-A NYPD-PD_AFtD_AG_MBS-A WLCFLPCL SWPT WRESBAL RRPONTSYD RRPONTSYAWARD IORB DFEDTAR DFEDTARU DFEDTARL "
         "REPO-TRIV1_TV_TOT-P REPO-TRIV1_TV_T-P REPO-TRIV1_TV_AG-P REPO-TRIV1_TV_CORD-P REPO-TRIV1_TV_O-P REPO-TRIV1_AR_CORD-P REPO-TRIV1_AR_O-P REPO-DVP_OV_TOT-P REPO-DVP_TV_OO-P REPO-DVP_AR_OO-P "
         "REPO-GCF_TV_TOT-P REPO-GCF_OV_TOT-P REPO-GCF_AR_T-P REPO-GCF_AR_AG-P REPO-GCF_TV_T-P REPO-GCF_TV_AG-P MMF-MMF_RP_wFICC-M MMF-MMF_RP_wFFI-M MMF-MMF_RP_wDFI-M MMF-MMF_RP_wFR-M MMF-MMF_RP_wOCP-M").split() \
    + ["FNYR-%s%s-A" % (k, s) for k in ("SOFR", "TGCR", "BGCR", "EFFR", "OBFR") for s in ("", "_1Pctl", "_25Pctl", "_75Pctl", "_99Pctl", "_UV")] + ["HAIRCUT-%s--median_haircut" % c for c in CLASSES]
BOOKS = sorted({i for _, ids in Q.BORROW + Q.LEND for i in ids} | {"FL892150005"})


def http(url, timeout=45, tries=3):
    err = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                b = r.read()
                return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except urllib.error.HTTPError as ex:
            err = RuntimeError("HTTP %d" % ex.code)                 # the address may hold a key: never in a message
            if ex.code in (400, 401, 403, 404):
                break
        except Exception as ex:  # noqa: BLE001
            err = RuntimeError(type(ex).__name__)
        time.sleep(2 * (k + 1))
    raise err


# ------------------------------------------------------------------------------------------------ readers, one a source
def read_fred(sid, key):
    code = "BOGZ1%sQ" % sid if re.match(r"FL\d{9}$", sid) else sid
    return [[x["date"], float(x["value"])] for x in json.loads(http(FRED % (code, key)))["observations"] if x["value"] not in (".", "")]


def read_yahoo(now):
    x = json.loads(http(YAHOO % (now.timestamp() + 86400)))["chart"]["result"][0]
    off, rows = x["meta"].get("gmtoffset") or 0, {}
    for t, p in zip(x["timestamp"], x["indicators"]["quote"][0]["close"]):
        if p:
            rows[datetime.fromtimestamp(t + off, timezone.utc).date().isoformat()] = round(p, 2)
    return [[d, rows[d]] for d in sorted(rows)]


def read_boc(code):
    return [[x["d"], float(x[code]["v"])] for x in json.loads(http(BOC % code))["observations"] if (x.get(code) or {}).get("v") not in (None, "")]


def read_boe(code):
    out = []
    for x in list(csv.reader(io.StringIO(http(BOE % code).decode("utf-8", "replace"))))[1:]:
        try:
            out.append([datetime.strptime(x[0], "%d %b %Y").date().isoformat(), float(x[1])])
        except (ValueError, IndexError):
            continue
    return out


def operation(o):
    """the New York Fed's own record of an operation, in billions. Its small-value tests are left out: they move no money that matters"""
    kind = (o.get("operationType") or "").lower()
    kind = "rep" if kind.startswith("repo") else "rev" if kind.startswith("rev") else ""
    det = o.get("details") or []
    part = lambda f: sum(x.get("amtAccepted") or 0 for x in det if f((x.get("securityType") or "").lower())) / 1e9  # noqa: E731
    rate = next((x[k] for x in det for k in ("percentOfferingRate", "percentAwardRate", "percentWeightedAverageRate") if x.get(k) is not None), None)
    return {"d": o.get("operationDate"), "m": o.get("maturityDate"), "k": kind, "fixed": o.get("operationMethod") == "Fixed Rate", "days": o.get("termCalenderDays") or 1, "amt": (o.get("totalAmtAccepted") or 0) / 1e9,
            "n": o.get("acceptedCpty"), "at": o.get("releaseTime"), "rate": rate, "tsy": part(lambda t: t.startswith("treas")), "mbs": part(lambda t: not t.startswith("treas")), "id": o.get("operationId")}


def merge_ops(old, new):
    """banked operations and the newest ones, each once; the later copy of an operation wins"""
    d = {}
    for o in list(old) + list(new):
        if o.get("operationDate") and o.get("operationId"):
            d[(o["operationDate"], o["operationId"])] = o
    return sorted((operation(o) for o in d.values()), key=lambda x: (x["d"], x["at"] or ""))


def merge_lent(old, new):
    seen, day = {}, defaultdict(float)
    for x in list(old) + list(new):
        if (x.get("operationType") or "") == "Securities Lending" and x.get("operationDate"):
            seen[(x["operationDate"], x.get("operationId"))] = (x.get("totalParAmtAccepted") or 0) / 1e9
    for (d, _), v in seen.items():
        day[d] += v
    return [[d, round(day[d], 3)] for d in sorted(day)]


def fresh_rates(board, sec, uns):
    """the desk engine has just read the newest reference rates: add the days the board, written in the morning, lacks"""
    n = 0
    for k in ("SOFR", "TGCR", "BGCR", "EFFR", "OBFR"):
        rows = (sec if k in ("SOFR", "TGCR", "BGCR") else uns or {}).get(k) or []
        base = board.get("FNYR-%s-A" % k) or []
        last = base[-1][0] if base else ""
        for r in rows:
            if r["date"] <= last or not base:
                continue
            n += 1
            base.append([r["date"], r["rate"]])
            for f, s, m in (("p1", "_1Pctl", 1), ("p25", "_25Pctl", 1), ("p75", "_75Pctl", 1), ("p99", "_99Pctl", 1), ("volume", "_UV", 1e9)):
                if r.get(f) is not None:
                    board.setdefault("FNYR-%s%s-A" % (k, s), []).append([r["date"], r[f] * m])
    have = lambda i: board[i][-1][0] if board.get(i) else ""  # noqa: E731
    sofr = {d: v for d, v in board.get("FNYR-SOFR-A") or []}
    p99, iorb = {d: v for d, v in board.get("FNYR-SOFR_99Pctl-A") or []}, C.clean(board.get("IORB"))
    for d in sorted(sofr):
        if d > have("D_SOFR_TAIL") and d in p99 and board.get("D_SOFR_TAIL"):
            board["D_SOFR_TAIL"].append([d, round((p99[d] - sofr[d]) * 100, 2)])
        q = C.on(iorb, d) if iorb else None
        if d > have("D_SOFR_ADMIN") and q and board.get("D_SOFR_ADMIN"):
            board["D_SOFR_ADMIN"].append([d, round((sofr[d] - q[1]) * 100, 2)])
    return n


def target_line(board):
    lo, hi = dict(map(tuple, C.clean(board.get("DFEDTARL")))), dict(map(tuple, C.clean(board.get("DFEDTARU"))))
    return C.join(board.get("DFEDTAR"), [[d, (lo[d] + hi[d]) / 2.0] for d in sorted(hi) if d in lo])


class Store:
    def __init__(self, s3, bucket, now):
        self.s3, self.bucket, self.now, self.notes = s3, bucket, now, {}

    def get(self, key):
        try:
            b = self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        except Exception:  # noqa: BLE001
            return None

    def put(self, key, doc, encoded=True, age=600):
        b = gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), 6)
        kw = {"ContentType": "application/json", "ContentEncoding": "gzip", "CacheControl": "max-age=%d" % age} if encoded else {"ContentType": "application/gzip"}
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=b, **kw)
        return len(b)

    def kept(self, name, make, days):
        """a private copy, asked again when it is `days` old; the old copy stands when the source does not answer"""
        key = KEEP + name + ".json.gz"
        old = self.get(key) or {}
        if old.get("v") and old.get("on", "") > (self.now - timedelta(days=days)).date().isoformat():
            return old["v"]
        try:
            v = make()
            if not v or (old.get("v") and len(v) < 0.9 * len(old["v"])):
                raise ValueError("short answer")
            self.put(key, {"on": self.now.date().isoformat(), "v": v}, encoded=False)
            return v
        except Exception as ex:  # noqa: BLE001
            self.notes[name] = "not read today (%s)%s" % (str(ex)[:60], ", copy of %s used" % old["on"] if old.get("v") else "")
            return old.get("v") or []

    def ask(self, name, make):
        try:
            return make()
        except Exception as ex:  # noqa: BLE001
            self.notes[name] = "not read today (%s)" % str(ex)[:60]
            return None


def gather(st, key, sec=None, uns=None):
    now = st.now
    rows = lambda h: [[d, v] for d, v in zip(h.get("dates") or [], h.get("values") or [])] if h else []  # noqa: E731
    with ThreadPoolExecutor(10) as pool:
        jobs = {i: pool.submit(st.get, "data/repo-history/%s.json" % re.sub(r"[^A-Za-z0-9_.-]", "_", i)) for i in BOARD}
        bank = pool.submit(st.get, "data/warm/nyfed-markets/hist/repo_ops.json.gz")
        lent = pool.submit(st.get, "data/warm/nyfed-markets/seclending-history.json.gz")
        gcf = pool.submit(st.get, "data/treasury-buyers/gcf-bank.json")
        new = pool.submit(st.ask, "the Fed's newest operations", lambda: json.loads(http(NYF + "/rp/all/all/results/last/40.json"))["repo"]["operations"])
        newl = pool.submit(st.ask, "the Fed's newest securities loans", lambda: json.loads(http(NYF + "/seclending/all/results/summary/last/12.json"))["seclending"]["operations"])
        fails = pool.submit(st.get, "data/warm/nyfed-research/dealer-fails-history.json")
        spx = pool.submit(st.kept, "spx", lambda: read_yahoo(now), 0)
        boc = {k: pool.submit(st.kept, "boc-" + k, lambda c=c: read_boc(c), 1) for k, c in (("corra", "AVG.INTWO"), ("target", "V39079"))}
        boe = {k: pool.submit(st.kept, "boe-" + k, lambda c=c: read_boe(c), 90) for k, c in (("repo", "IUDGRON"), ("bank", "IUDBEDR"))}
        board = {i: C.clean(rows(j.result())) for i, j in jobs.items()}
        out = {"spx": spx.result(), "boc": {k: j.result() for k, j in boc.items()}, "boe": {k: j.result() for k, j in boe.items()}, "gcf_index": (gcf.result() or {}).get("days") or []}
        f = fails.result() or {}
        out["fails_old"] = {k: [[d, v] for d, v in zip(f.get("weeks") or [], (f.get("values") or {}).get(c) or []) if v is not None] for k, c in (("ft", "treasury.deliver"), ("fm", "mbs.deliver"))}
        if not out["fails_old"]["ft"]:
            st.notes["failed deliveries before 1998"] = "the banked file was not there"
        ops = merge_ops((((bank.result() or {}).get("payload") or {}).get("repo") or {}).get("operations") or [], new.result() or [])
        out["lent"] = merge_lent((lent.result() or {}).get("rows") or [], newl.result() or [])
    with ThreadPoolExecutor(3) as pool:                              # FRED refuses many questions at once
        fr = {i: pool.submit(st.kept, "fred-" + i, lambda i=i: read_fred(i, key), 0 if i == "DTB3" else 7) for i in ["DTB3", "GDP"] + BOOKS}
        out["fred"] = {i: j.result() for i, j in fr.items()}
    gone = [i for i in BOARD if not board.get(i)]
    if gone:
        st.notes["the board"] = "no history for " + ", ".join(gone[:12])
    st.fresh = fresh_rates(board, sec or {}, uns or {})
    out.update({"board": board, "target": target_line(board)})
    out["fed_open"], out["made"], out["rrp"] = Q.ops_days(ops, [r[0] for r in out["spx"]] or [])
    return out


EVENTS = "data/market-events.json"          # written by justhodl-auction-desk with aws/shared/market_events.py: one list for every page
GROUPS = {"top_ample": "top", "top_tight": "tight", "shock_tight": "dry", "shock_easy": "shock", "known": "known"}
SCARES = (("2007-08-09", "Money market freeze"), ("2008-03-14", "Bear Stearns rescued"))   # two repo scares more, shown here and never averaged


def events_list(st, since="1996-01-01"):
    """the dated tops, crashes and money squeezes that this page and the auctions page share"""
    doc = st.get(EVENTS) or {}
    out = [{"id": e["group"][:1] + e["d"].replace("-", ""), "date": e["d"], "name": e["name"], "kind": GROUPS[e["group"]], "fall": e.get("fall"), "money": e.get("money")}
           for e in doc.get("events") or [] if e.get("group") in GROUPS and e["d"] >= since]
    if sum(1 for e in out if e["kind"] == "top") < 5 or sum(1 for e in out if e["kind"] == "dry") < 3:
        raise RuntimeError("the shared list of market dates is missing, so yesterday's page stays")
    out += [{"id": "k" + d.replace("-", ""), "date": d, "name": n, "kind": "known", "fall": None, "money": None} for d, n in SCARES if d not in {e["date"] for e in out}]
    return sorted(out, key=lambda e: e["date"]), doc.get("rules") or {}


def run(s3, bucket, key, now=None, sec=None, uns=None, score=None):
    now = now or datetime.now(timezone.utc)
    t0, st = time.time(), Store(s3, bucket, now)
    raw = gather(st, key, sec, uns)
    t1 = time.time()
    if not raw["board"].get("FNYR-SOFR-A") or not raw["board"].get("D_REPO_TARGET") or len(raw["spx"]) < 5000:
        raise RuntimeError("the repo rate or the index is missing, so yesterday's page stays")
    events, rules = events_list(st)
    doc, hist = Q.build(raw, events, now.date().isoformat(), now.isoformat(timespec="seconds"), score, st.notes)
    doc["rules"] = rules
    a = st.put(HIST, hist)
    b = st.put(DOC, doc)
    return {"ok": True, "as_of": doc["as_of"], "bytes": [b, a], "read_s": round(t1 - t0, 1), "build_s": round(time.time() - t1, 1), "fresh": st.fresh, "notes": st.notes, "unusual": doc["meter"]["now"]}
