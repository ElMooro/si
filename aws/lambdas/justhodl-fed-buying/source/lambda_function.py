"""justhodl-fed-buying - how much US Treasury debt the Federal Reserve buys, day by day.

Khalid, 2026-12-24: "also build another engine and icon below go for fed buying of us treasuries i want to know how much they
bought that day whats their current total purchases and whats their futures planned purchases".

The day: every operation of the New York Fed's trading desk with the securities bought.  The totals: what was bought this month,
this year, over twelve months and since 2005, beside what the Fed owns now, so a purchase total is never read as growth.  The
plan: the desk's own schedule file, dates, maturities and largest sizes, and nothing past its last line.  Also what falls due and
is rolled into new issues, how much of each issue the Fed owns, every buying programme since 2005 and what markets did.

Publishers' own numbers only: the New York Fed's markets data and schedule, and the weekly holdings (Federal Reserve H.4.1, kept
by FRED).  The arithmetic is in fb_build, the file readers in fb_read.  Keeps the operations and each last good answer in a private
bank, fed-buying-bank/v1/, so a source that does not answer costs a day, not the page.
Writes data/fed-buying.json and data/fed-buying/history.json.  Starts nothing, logs no signal.

Khalid, 2026-12-27: "Also in Fed Treasury buying: make sure you include Repo, Reverse Repo, swaps and all their historical chart
and numbers".  Those are built in fm_build from the operations that justhodl-nyfed-markets-full keeps, the newest ones asked here,
and the weekly balances; they go to data/fed-buying/money.json and money-history.json, and a fault there never holds the purchases
back.

Khalid, 2027-01-01: "Also add Discount Window borrowing and emergency liquidity facility loans".  Built in fm_loans from the weekly
release into data/fed-buying/loans.json.  The phone app's small copies of all of it are written last (aws/shared/phone_fed.py)."""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
import gzip
import json
import os
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import fb_build as B
import fb_read as R
import fm_build as M
import fm_loans as L

ENGINE, VERSION = "justhodl-fed-buying", "1.2.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC, HIST, BANK = "data/fed-buying.json", "data/fed-buying/history.json", "fed-buying-bank/v1/"
BUYERS, SPX = "data/treasury-buyers.json", "data/quant-tools/spx.json"
API = "https://markets.newyorkfed.org/api"
FILE = "https://www.newyorkfed.org/medialibrary/media/markets/treasury-securities-schedule/current-schedule.csv"
PAGE = "https://www.newyorkfed.org/markets/domestic-market-operations/monetary-policy-implementation/treasury-securities/treasury-securities-operational-details"
FRED = "https://api.stlouisfed.org/fred/series/observations?file_type=json&series_id=%s&api_key=%s&observation_start=1989-01-01"
UA = {"User-Agent": "Mozilla/5.0 (compatible; JustHodl-research/1.0)", "Accept-Encoding": "gzip"}
FIRST = 2005                                                       # the New York Fed's record of operations starts in August 2005
OWN_IDS = ("RAGSOTBO", "TREAST")                                   # the same weekly line under its old and its new name
LEFT = {"0-1": ("TREAS15", "TREAS1590", "TREAS911Y"), "1-5": ("TREAS1T5",), "5-10": ("TREAS5T10",), "10+": ("TREAS10Y",)}
OTHER = ("FYGFDPUN", "WRESBAL", "DGS10")
MONEY, MONEYH, DESK = "data/fed-buying/money.json", "data/fed-buying/money-history.json", "data/warm/nyfed-markets/hist/%s.json.gz"
LOANS = "data/fed-buying/loans.json"                                # the discount window and the emergency programmes (fm_loans)
WEEKLY = ("WORAL", "H41RESPPALGTRFNWW", "WLRRAL", "WLRRAFOIAL", "SWPT")             # repo, of it foreign; reverse repo, of it foreign; swaps


def client():
    import boto3
    return boto3.client("s3", region_name="us-east-1")


def get_json(s3, key):
    try:
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    except Exception:  # noqa: BLE001
        return None


def put_json(s3, key, doc, encoded=True, age=300):
    b = gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), 6)
    kw = {"ContentType": "application/json" if encoded else "application/gzip", "CacheControl": "max-age=%d" % age}
    if encoded:
        kw["ContentEncoding"] = "gzip"
    s3.put_object(Bucket=BUCKET, Key=key, Body=b, **kw)
    return len(b)


def http(url, timeout=60, tries=3):
    err = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                b = r.read()
                return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except urllib.error.HTTPError as ex:
            err = RuntimeError("HTTP %d" % ex.code)                # the address may hold a key: never in a message
            if ex.code in (400, 401, 403, 404):
                break
        except Exception as ex:  # noqa: BLE001
            err = RuntimeError(type(ex).__name__)
        time.sleep(3 * (k + 1))
    raise err


def fred_key():
    from managed_secret import managed_secret
    return managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))


class Inputs:
    def __init__(self, s3, now):
        self.s3, self.now, self.notes, self.read = s3, now, {}, {}

    def kept(self, name, make, good):
        """make(), kept when it is new; the last good answer when the source does not give one"""
        key = BANK + name + ".json.gz"
        old = get_json(self.s3, key) or {}
        try:
            v = json.loads(json.dumps(make()))
            if not good(v):
                raise ValueError("nothing usable in the answer")
            self.read[name] = self.now.date().isoformat()
            if v != old.get("v"):
                put_json(self.s3, key, {"on": self.read[name], "v": v}, encoded=False)
            return v
        except Exception as ex:  # noqa: BLE001
            self.notes[name] = "not read today (%s)%s" % (str(ex)[:80], ", last good copy of %s used" % old["on"] if old.get("v") else "")
            self.read[name] = old.get("on")
            return old.get("v")

    def operations(self):
        """every operation since 2005: the first run reads them year by year, later runs only the last six weeks"""
        bank = (get_json(self.s3, BANK + "operations.json.gz") or {}).get("v") or []
        ask = "/tsy/all/results/details/search.json?startDate=%s&endDate=%s"
        today = self.now.date()
        spans = [((today - timedelta(days=45)).isoformat(), (today + timedelta(days=1)).isoformat())] if len(bank) > 1500 else [("%d-01-01" % y, "%d-12-31" % y) for y in range(FIRST, today.year + 1)]
        fresh = []

        def make():
            for a, z in spans:
                fresh.extend(R.auctions(json.loads(http(API + ask % (a, z), 90))))
            return R.merge(bank, fresh)
        ops = self.kept("operations", make, lambda v: len(v) > 1800 and len(v) >= len(bank)) or bank
        if ops and not any(o.get("operationId") == ops[-1]["id"] for o in fresh):
            try:                                                   # the last operation is older than six weeks
                fresh += R.auctions(json.loads(http(API + "/tsy/all/results/details/last/4.json")))
            except Exception as ex:  # noqa: BLE001
                self.notes["last operation"] = str(ex)[:80]
        return ops, fresh

    def weeks(self):
        return self.kept("soma_weeks", lambda: R.soma_weeks(json.loads(http(API + "/soma/summary.json"))), lambda v: len(v) > 1200)

    def owned(self, day):
        def make():
            on, rows = R.holdings(json.loads(http(API + "/soma/tsy/get/all/asof/%s.json" % day)))
            return {"on": on, "rows": rows}
        return self.kept("owned", make, lambda v: v["on"] and len(v["rows"]) > 200)

    def schedule(self):
        return self.kept("schedule", lambda: R.schedule(http(FILE).decode("utf-8", "replace")), lambda v: len(v) > 0) or []

    def table(self):
        return self.kept("periods", lambda: R.periods(http(PAGE).decode("utf-8", "replace")), lambda v: len(v) >= 90) or []

    def fred(self):
        key, out = {}, {}
        for i in OWN_IDS + tuple(x for q in LEFT.values() for x in q) + OTHER + WEEKLY + L.IDS:         # one at a time: the free lane has a pace
            if i in L.IDS:                                         # a programme that ended long ago has nothing new: its kept line is enough
                old = (get_json(self.s3, BANK + "fred_" + i + ".json.gz") or {}).get("v")
                if old and (self.now.date() - datetime.fromisoformat(old[-1][0]).date()).days > 400:
                    out[i], self.read["fred_" + i] = old, old[-1][0]
                    continue
            def make(i=i):
                key.setdefault("k", None) or key.update(k=fred_key())
                return [[o["date"], float(o["value"])] for o in json.loads(http(FRED % (i, key["k"]))).get("observations") or [] if o.get("value") not in (None, "", ".")]
            out[i] = self.kept("fred_" + i, make, lambda v: len(v) > 100) or []
            time.sleep(0.15)
        return out


def money(s3, q, fred, spx, now, today):
    """repo, reverse repo and swaps: (document, history), or None with a note when a source is missing"""
    try:
        bank = {}
        for k, a, b in (("repo_ops", "repo", "operations"), ("fxs_all", "fxSwaps", "operations"), ("ambs_ops", "ambs", "auctions")):
            bank[k] = ((((get_json(s3, DESK % k) or {}).get("payload") or {}).get(a) or {}).get(b)) or []
        if len(bank["repo_ops"]) < 8000 or len(bank["fxs_all"]) < 1500:
            raise RuntimeError("the kept operations could not be read")
        new = {}
        for k, u, a in (("newest repo operations", "/rp/all/all/results/last/40.json", "repo"), ("newest swaps", "/fxs/usdollar/last/20.json", "fxSwaps")):
            try:
                new[a] = json.loads(http(API + u))[a]["operations"]
            except Exception as ex:  # noqa: BLE001 - the kept ones are at most a day older
                q.notes[k] = "not read today (%s), the kept ones are used" % str(ex)[:60]
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "fm_old.json"), encoding="utf-8") as fh:
            old = json.load(fh)
        ops = M.merge([M.operation(o) for o in bank["repo_ops"] if M.operation(o)], [M.operation(o) for o in new.get("repo") or []], M.op_key)
        swaps = M.merge(M.old_swaps(old), [M.swap(x) for x in bank["fxs_all"] + (new.get("fxSwaps") or [])], M.sw_key)
        doc, hist = M.build(ops, swaps, fred, old, bank["ambs_ops"], spx, now.isoformat(timespec="seconds"), today, {k: v for k, v in q.notes.items() if "newest" in k or k[5:] in WEEKLY}, {k: q.read.get("fred_" + k) for k in WEEKLY})
        return dict(doc, engine=ENGINE, version=VERSION), hist
    except Exception as ex:  # noqa: BLE001
        q.notes["repo, reverse repo and swaps"] = "not renewed today (%s)" % str(ex)[:120]
        return None


def loans(s3, q, fred, now):
    """the discount window and the emergency programmes, or None with a note when a line is missing"""
    try:
        notes = {k: v for k, v in q.notes.items() if k[5:] in L.IDS}
        return dict(L.build(fred, now.isoformat(timespec="seconds"), notes, {i: q.read.get("fred_" + i) for i in L.IDS}), engine=ENGINE, version=VERSION)
    except Exception as ex:  # noqa: BLE001
        q.notes["discount window and emergency programmes"] = "not renewed today (%s)" % str(ex)[:120]
        return None


def phone(s3, log=print):
    """the phone app's small copies; without them the phone keeps the last ones"""
    try:
        import phone_fed
        return phone_fed.write(s3, BUCKET, ENGINE, VERSION, log)
    except Exception as ex:  # noqa: BLE001
        log("phone copies not written: %s %s" % (type(ex).__name__, str(ex)[:120]))
        return None


def joined(old, new):
    """the weekly holdings line under its two names; the overlap must be the same number or the older part is left out"""
    if not old or not new:
        return new or old, True
    a, b = dict(map(tuple, old)), dict(map(tuple, new))
    same = [d for d in a if d in b]
    ok = len(same) > 500 and max(abs(a[d] / b[d] - 1) for d in same) < 0.002
    return ([r for r in old if r[0] < new[0][0]] if ok else []) + new, ok


def run(event, now, log=print):
    t0, s3 = time.time(), client()
    today = now.astimezone(ZoneInfo("America/New_York")).date().isoformat()
    q = Inputs(s3, now)
    with ThreadPoolExecutor(5) as pool:
        got = {n: pool.submit(getattr(q, n)) for n in ("operations", "weeks", "schedule", "table", "fred")}
        got = {n: f.result() for n, f in got.items()}
    (ops, fresh), weeks, sch, table, fred = got["operations"], got["weeks"], got["schedule"], got["table"], got["fred"]
    if not ops or not weeks:
        raise RuntimeError("operations or holdings could not be read: %s" % q.notes)      # the last good page stays
    own = q.owned(weeks[-1]["d"]) or {"on": None, "rows": []}
    m = lambda rows: [[d, v * 1e6] for d, v in rows]  # noqa: E731 - FRED keeps these lines in millions
    line, ok = joined(fred["RAGSOTBO"], fred["TREAST"])
    if not ok:
        q.notes["holdings before 2003"] = "the two names of the weekly line disagree, the older part is left out"
    long = m(line)
    if long and long[-1][0] < weeks[-1]["d"]:                      # FRED follows the New York Fed by a few hours
        long.append([weeks[-1]["d"], weeks[-1]["total"]])
    mature = {}
    for k, ids in LEFT.items():
        by = [dict(map(tuple, m(fred[i]))) for i in ids]
        mature[k] = [[d, sum(x[d] for x in by)] for d in sorted(by[0]) if all(d in x for x in by)]
    px = get_json(s3, SPX) or {}
    spx = [[d, c] for d, c in zip(px.get("d") or [], px.get("c") or []) if c]
    addons = {r["m"]: (r.get("auction_addons") or 0.0) * 1e9 for r in (get_json(s3, BUYERS) or {}).get("history") or []}
    if not addons:
        q.notes["rolled at auction"] = "the Treasury buyers document could not be read"
    per = B.periods(table, ops, today)
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), "today": today, "last_day": B.last_day(ops, fresh, own["rows"]),
           "plan": B.plan(sch, table, ops, today), "totals": B.windows(ops, per, today), "purposes": B.purposes(per), "periods": per,
           "owns": B.owns(weeks, long, m(fred["FYGFDPUN"])), "weeks": [[w["d"], B.bn(w["total"], 1), B.bn(w["bills"], 1)] for w in weeks[-60:]], "years": B.flows(ops, weeks, addons, today) if addons else [],
           "due": B.due(own["rows"], own["on"], today) if own["rows"] else None, "issues": B.issues(own["rows"]),
           "programmes": B.programmes(ops, long, spx, fred["DGS10"], today) if spx else [], "tests": B.tests(long, spx, fred["DGS10"], ops) if spx else [],
           "recent": [{"d": o["d"], "k": o["k"], "side": o["side"], "bn": B.bn(o["a"], 3), "cover": round(o["b"] / o["a"], 1) if o["b"] and o["a"] else None, "lo": o["lo"], "hi": o["hi"], "id": o["id"], "test": B.small(o)} for o in reversed(ops[-60:])],
           "runoffs": B.RUNOFFS, "count": {"ops": len(ops), "first": ops[0]["d"]}, "read": q.read, "notes": q.notes, "sources": SOURCES}
    cash, owed = money(s3, q, fred, spx, now, today), loans(s3, q, fred, now)
    out = {"ok": True, "today": today, "money": cash and {"as_of": cash[0]["as_of"], "checks": cash[0]["checks"], "open": [cash[0]["repo"]["open"], cash[0]["rrp"]["open"], cash[0]["swaps"]["open"]]}, "last": [doc["last_day"]["d"], doc["last_day"]["bought"]], "plan": doc["plan"] and [doc["plan"]["from"], doc["plan"]["to"], doc["plan"]["total"], doc["plan"]["done"], doc["plan"]["left"]],
           "owns": [doc["owns"]["d"], doc["owns"]["kinds"][0]["bn"]], "count": doc["count"], "window": owed and [owed["as_of"], owed["window"]["bn"], owed["rescue"]["bn"], owed["checks"]], "notes": q.notes}
    if (event or {}).get("dry"):
        return dict(out, dry=True, seconds=round(time.time() - t0, 1))
    hist = B.history(ops, weeks, long, mature, spx, fred["DGS10"], m(fred["FYGFDPUN"]), m(fred["WRESBAL"]))
    size = {"history": put_json(s3, HIST, hist, age=900), "doc": put_json(s3, DOC, doc)}
    if cash:
        size.update(money_history=put_json(s3, MONEYH, cash[1], age=900), money=put_json(s3, MONEY, cash[0]))
    if owed:
        size.update(loans=put_json(s3, LOANS, owed, age=900))
    size.update(phone=phone(s3, log))
    log("wrote %s in %.0f s" % (size, time.time() - t0))
    return dict(out, bytes=size, seconds=round(time.time() - t0, 1))


SOURCES = [
    ["New York Fed, Treasury purchase and sale operations", "https://www.newyorkfed.org/markets/desk-operations/treasury-securities"],
    ["New York Fed, planned amounts and schedule", PAGE],
    ["New York Fed, what the Fed owns (System Open Market Account)", "https://www.newyorkfed.org/markets/soma-holdings"],
    ["Federal Reserve H.4.1, weekly holdings and bank reserves (kept by FRED)", "https://www.federalreserve.gov/releases/h41/"],
    ["US Treasury, auction results: what the Fed rolled over (through the Treasury buyers engine)", "https://fiscaldata.treasury.gov/datasets/treasury-securities-auctions-data/"],
    ["New York Fed, repo and reverse repo operations since July 2000", "https://www.newyorkfed.org/markets/desk-operations/repo"],
    ["New York Fed, central bank swaps", "https://www.newyorkfed.org/markets/desk-operations/central-bank-liquidity-swap-operations"],
    ["Federal Reserve, every dollar swap of 2007 to 2010", "https://www.federalreserve.gov/regreform/reform-swaplines.htm"],
    ["Federal Reserve, weekly releases since June 1996 and quarterly accounts since 1945", "https://www.federalreserve.gov/releases/h41/"],
    ["FRED, federal debt held by the public and the 10-year yield", "https://fred.stlouisfed.org/series/FYGFDPUN"],
]


def lambda_handler(event, context):
    r = run(event, datetime.now(timezone.utc))
    print(json.dumps(r, default=str)[:4000])
    return r
