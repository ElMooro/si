"""justhodl-risk-on-off - is today risk on or risk off, how strongly, since when, and what would flip it.

Khalid, Dec 31 2026: "Add a risk engine and page that shows risk on and risk off based on metrics of course".

28 metrics vote, one vote each: those that held up in the crises of 1998, 2008 and 2020 and passed the other rules of ro_metrics.py (Khalid,
Jan 1 2027: "when i see history always they must have sustained 1998 crisis, 2008, 2019 crisis"). 59 more are shown with the reason why they
have no vote. The call changes only when about two thirds of the votes agree. What a vote is: ro_metrics.py. How the call and its record are made:
ro_core.py. Other engines (Market regime, Final decisions, Best trades) read this call, so there is one answer.
What it reads: closes the asset-returns engine keeps, FRED, Yahoo, Japan's Ministry of Finance, the stress index of the Office of Financial
Research, and four of our own documents. His TradingView lists themselves are tested once a week by scripts/risk_lists. Every outside source has a private copy: one that does not answer costs a day, not a metric.
What it writes: data/risk-on-off.json, data/risk-on-off/history.json, data/risk-on-off/m/<metric>.json, and data/risk-on-off/calls.json, where
each day's call is written once and never again, so the calls made from now on can be graded as they were said."""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
try:  # our own addresses answer only a caller with the service pass
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001
    pass
import csv
import gzip
import io
import json
import os
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import ro_build as B
import ro_metrics as M

ENGINE, VERSION = "justhodl-risk-on-off", "2.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC, HIST, ONE, CALLS = "data/risk-on-off.json", "data/risk-on-off/history.json", "data/risk-on-off/m/%s.json", "data/risk-on-off/calls.json"
BANK = "risk-on-off-bank/v1/"                                    # outside data/: raw closes are never handed out
RETURNS = "asset-returns-bank/%s.json.gz"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36", "Accept-Encoding": "gzip"}
FRED = "https://api.stlouisfed.org/fred/series/observations?file_type=json&series_id=%s&observation_start=1984-01-01&api_key=%s"
YAHOO = "https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=315532800&period2=%d&interval=1d"
OFR = "https://www.financialresearch.gov/financial-stress-index/data/fsi.csv"
MOF = ("https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/historical/jgbcme_all.csv", "https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/jgbcme.csv")
H10 = {"HKD": ("DEXHKUS", 1), "SEK": ("DEXSDUS", 1), "DKK": ("DEXDNUS", 1), "CHF": ("DEXSZUS", 1), "NZD": ("DEXUSNZ", -1)}     # the Fed's daily rates; -1: dollars for one of them
LEAST = 23                                                       # of the 28 votes; with fewer the last page stays


def client():
    import boto3
    return boto3.client("s3")


def get_json(s3, key):
    try:
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    except Exception as ex:  # noqa: BLE001
        if key == CALLS and "NoSuchKey" not in repr(ex) and "404" not in repr(ex) and not isinstance(ex, KeyError):
            raise                                                 # the log of what was said is never started over because of one bad read
        return None


def put_json(s3, key, doc, public=True):
    b = gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), 6)
    kw = {"ContentType": "application/json" if public else "application/gzip", "CacheControl": "max-age=600"}
    if public:
        kw["ContentEncoding"] = "gzip"
    s3.put_object(Bucket=BUCKET, Key=key, Body=b, **kw)
    return len(b)


def http(url, timeout=60, tries=3, text=False):
    err = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as x:
                b = x.read()
                b = gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
                return b.decode("utf-8-sig", "replace") if text else json.loads(b)
        except urllib.error.HTTPError as ex:
            err = RuntimeError("HTTP %d" % ex.code)              # the address may hold a key: never in a message
            if ex.code in (400, 401, 403, 404):
                break
        except Exception as ex:  # noqa: BLE001
            err = RuntimeError(type(ex).__name__)
        time.sleep(2 * (k + 1))
    raise err


def day_of(t, off=0):
    return t[:10] if isinstance(t, str) else (datetime(1970, 1, 1) + timedelta(seconds=(t / 1000 if abs(t) > 4e10 else t) + off)).date().isoformat()


def session(t, zone, off):
    """the exchange's own date of a bar: many bars are stamped at its midnight"""
    try:
        from zoneinfo import ZoneInfo
        return (datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=t)).astimezone(ZoneInfo(zone)).date().isoformat()
    except Exception:  # noqa: BLE001
        return day_of(t, off + 3600)


class Sources:
    def __init__(self, s3, now):
        self.s3, self.now, self.notes, self.keys, self.rows = s3, now, {}, {}, {}
        # a session still running is not a close: 21:10 UTC is after the US close in summer and in winter
        done = (now.hour, now.minute) >= (21, 10)
        self.last = (now if done else now - timedelta(days=1)).date().isoformat()

    def key(self):
        if "fred" not in self.keys:
            from managed_secret import managed_secret
            self.keys["fred"] = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
        return self.keys["fred"]

    def fred(self, sid):
        return [(x["date"], float(x["value"])) for x in http(FRED % (sid, self.key()))["observations"] if x["value"] not in (".", "")]

    def yahoo(self, sym):
        x = http(YAHOO % (urllib.parse.quote(sym), time.time() + 86400))["chart"]["result"][0]
        off, zone, c = x["meta"].get("gmtoffset") or 0, x["meta"].get("exchangeTimezoneName") or "", x["indicators"]["quote"][0]["close"]
        return sorted({session(t, zone, off): p for t, p in zip(x["timestamp"], c) if p}.items())

    def bank(self, sym):
        d = get_json(self.s3, RETURNS % urllib.parse.quote(sym, safe="")) or {}
        return [(a, float(b)) for a, b in d.get("rows") or [] if b]

    def warehouse(self, sid):
        """the years FRED no longer hands out, from our own warehouse; asked once"""
        o, out = http(PROXY + "/series?id=FRED:" + sid, timeout=90), {}
        for b in o.get("bars") or o.get("obs") or []:
            t, v = (b[0], b[-1]) if isinstance(b, (list, tuple)) else (b.get("time", b.get("t", b.get("date"))), b.get("close", b.get("c", b.get("value", b.get("v")))))
            if v is not None:
                out[day_of(t)] = float(v)
        return sorted(out.items())

    def ofr(self):
        t = list(csv.DictReader(io.StringIO(http(OFR, text=True))))
        return [(x["Date"], float(x["OFR FSI"])) for x in t if x.get("OFR FSI")]

    def japan(self):
        """Japan's own 2-year yield: every day since 1974, and the month that is running"""
        out = {}
        for u in MOF:
            k = None
            for x in csv.reader(io.StringIO(http(u, text=True))):
                if x and x[0] == "Date":
                    k = x.index("2Y")
                elif k and len(x) > k and x[0].count("/") == 2 and x[k] not in ("", "-"):
                    a, b, c = x[0].split("/")
                    out["%s-%02d-%02d" % (a, int(b), int(c))] = float(x[k])
        return sorted(out.items())

    def fx(self, c):
        """how many of a currency buy one dollar: the official daily rate, and the market's for the days it is not out yet"""
        if c == "CLP":                                            # the BIS's daily rate since 1982, put in the bank every Saturday by scripts/risk_lists
            old = self.kept("before-CLP", lambda: self.yahoo("CLP=X"), once=True)
        else:
            sid, k = H10[c]
            old = [(d, v ** k) for d, v in self.kept(sid, lambda: self.fred(sid))]
        out = list(old)
        for d, v in self.kept(c + "=X", lambda: self.yahoo(c + "=X")):
            if (not out or d > out[-1][0]) and (not out or abs(v / out[-1][1] - 1) < .15):       # a misprint is no move
                out.append((d, v))
        return out

    def older(self, new, key, sym):
        """a fund and, before its first day, the same fund's older shares"""
        old = self.kept(key, lambda: self.yahoo(sym), once=True)
        if not new:
            return []
        at = [v for d, v in old if d <= new[0][0]]
        return [(d, v * new[0][1] / at[-1]) for d, v in old if d < new[0][0]] + new if at else new

    def kept(self, name, make, once=False):
        """today's answer, and before it the years a source has stopped serving, from the copy"""
        key = BANK + urllib.parse.quote(name, safe="") + ".json.gz"
        old = get_json(self.s3, key) or {}
        have = [tuple(x) for x in old.get("rows") or []]
        if once and have:
            return have
        try:
            new = sorted(make())
            if len(new) < 200 and len(new) < .5 * len(have) or not new:
                raise ValueError("%d rows" % len(new))
            rows = [x for x in have if x[0] < new[0][0]] + new
            put_json(self.s3, key, {"on": self.now.date().isoformat(), "rows": rows}, public=False)
            return rows
        except Exception as ex:  # noqa: BLE001
            self.notes[name] = "not read today (%s)%s" % (str(ex)[:80], ", copy of %s used" % old["on"] if have else "")
            return have

    def own(self, what):
        if what == "em":                                          # the fund of 1994 and, from its first day, the one with dividends
            return self.older(self.bank("EEM"), "before-EM", "VEIEX")
        if what == "vpl":
            return self.older(self.kept("VPL", lambda: self.yahoo("VPL")), "before-VPL", "VPACX")
        if what == "jp2":
            return self.kept("jp2", self.japan)
        if what.startswith("fx"):
            return self.fx(what[2:])
        if what == "ofr":
            return self.kept("ofr", self.ofr)
        if what == "hibeta":
            x = get_json(self.s3, "data/beta-leaders/series.json") or {}
            return list(zip(x.get("d") or [], x.get("run") or []))
        if what == "vrp":
            x = get_json(self.s3, "data/quant-tools/market.json") or {}
            return list(zip(x.get("d") or [], x.get("vrp") or []))
        if what == "ciss":
            x = ((get_json(self.s3, "data/ciss-sovereign-history.json") or {}).get("series") or {}).get("CISS_US") or {}
            return list(zip(x.get("d") or [], x.get("v") or []))
        x = self.table()
        f = {"a200": lambda z: 100 * z["a200"] / z["n200"] if (z["n200"] or 0) > 100 else None, "a50": lambda z: 100 * z["a50"] / z["n50"] if (z["n50"] or 0) > 100 else None,
             "nhnl": lambda z: 100 * (z["nh"] - z["nl"]) / z["n"], "ad": lambda z: (z["adv"] - z["dec"]) / z["n"]}[what]
        return [(z["day"], f(z)) for z in x if z["n"]]

    def table(self):
        if "breadth" not in self.keys:
            d = get_json(self.s3, "data/sp500-breadth.json") or {}
            self.keys["breadth"] = [dict(zip(d["cols"], x)) for x in d.get("rows") or []]
        return self.keys["breadth"]

    def read(self, name):
        kind, sid = name.split(":", 1)
        if kind == "bank":
            rows = self.bank(sid)
            if sid == "^GSPC":                                    # the bank begins in 1990
                old = self.kept("before-SPX", lambda: self.yahoo("^GSPC"), once=True)
                rows = [x for x in old if rows and x[0] < rows[0][0]] + rows
        elif kind == "fred":
            rows = self.kept(sid, lambda: self.fred(sid))
            if sid.startswith("BAML"):                            # FRED hands out three years of these
                old = self.kept("before-" + sid, lambda: self.warehouse(sid), once=True)
                rows = [x for x in old if rows and x[0] < rows[0][0]] + rows if rows else old
        elif kind == "yahoo":
            rows = self.kept(sid, lambda: self.yahoo(sid))
        else:
            rows = self.own(sid)
        return [(d, v) for d, v in rows if d <= self.last]

    def load(self):
        self.key(), self.table()
        names = ["bank:" + x for x in M.BANK] + ["fred:" + x for x in M.FRED] + ["yahoo:" + x for x in M.YAHOO] + ["own:" + x for x in M.OWN]

        def make(n):
            try:
                return self.read(n)
            except Exception as ex:  # noqa: BLE001
                self.notes[n] = "left out today (%s)" % type(ex).__name__
                return []
        with ThreadPoolExecutor(8) as pool:
            self.rows = dict(zip(names, pool.map(make, names)))
        for n, x in self.rows.items():
            if not x:
                self.notes.setdefault(n, "no rows")
        return self.rows.get


def log(before, doc, stamp):
    """each day's call as it was said; a day that is in the log stays as it is"""
    rows, c = list((before or {}).get("rows") or []), doc["call"]
    if not rows or rows[-1][0] < doc["as_of"]:
        rows.append([doc["as_of"], c["state"], c["on"], c["off"], c["of"], c["score"], stamp])
    return {"engine": ENGINE, "cols": ["day", "call", "on", "off", "of", "score", "said_at"], "rows": rows}


def run(event, now, s3=None):
    t0, s3 = time.time(), s3 or client()
    src = Sources(s3, now)
    get = src.load()
    days = [d for d, _ in get("bank:^GSPC") or [] if d >= "1985-01-01"]
    if len(days) < 5000:
        raise RuntimeError("no S&P 500; the last page stays")
    t1 = time.time()
    doc, hist, ones = B.build(days, get)
    if doc["call"]["of"] < LEAST:
        raise RuntimeError("only %d of %d votes; the last page stays: %s" % (doc["call"]["of"], len(M.VOTERS), src.notes))
    stamp = now.isoformat(timespec="seconds")
    calls = log(get_json(s3, CALLS), doc, stamp)
    at = dict(zip(hist["d"], hist["on"]))
    redrawn = [x[0] for x in calls["rows"] if x[0] in at and at[x[0]] != int(x[1] == "on")]
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": stamp, **doc, "said": {"from": calls["rows"][0][0], "days": len(calls["rows"]), "redrawn": redrawn}, "notes": src.notes,
           "missing": [x[2] for x in M.LIST if x[0] not in {m["id"] for m in doc["metrics"]}]}
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(lambda kv: put_json(s3, ONE % kv[0], kv[1]), ones.items()))
    put_json(s3, HIST, hist)
    put_json(s3, CALLS, calls)
    size = put_json(s3, DOC, doc)
    return {"ok": True, "as_of": doc["as_of"], "call": doc["call"], "record": {p: {k: doc["record"][p].get(k) for k in ("fall_on", "fall_off", "luck", "order")} for p in ("early", "late")}, "changed": doc["changed"],
            "crisis": {k: doc["record"]["crisis"][k]["s"] for k in ("c98", "c08", "c20", "repo")}, "slipped": doc["slipped"], "no_covid": doc["record"]["late"]["no_covid"], "spells": len(doc["spells"]), "redrawn": redrawn, "missing": doc["missing"], "notes": src.notes, "bytes": size, "read_s": round(t1 - t0, 1), "seconds": round(time.time() - t0, 1)}


def lambda_handler(event, context):
    try:
        out = run(event, datetime.now(timezone.utc))
    except Exception:
        print(traceback.format_exc()[-1500:])
        raise
    print(json.dumps(out, default=str)[:6000])
    return out
