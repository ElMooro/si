"""justhodl-market-cycle - how long bull and bear markets last in every asset class, how old today's are, how much time may be left,
and where they turned.

Khalid, Dec 30 2026: "Another one called market cycle that tracks the length of asset classes bull and bear markets and how many days
or month they still have in that cycle also it tracks their turning points".

What it reads: 45 markets' daily closes - Yahoo, FRED (its publisher stands in when FRED is late), funds with dividends from FMP, and
the closes the cross-asset returns engine already keeps. Every source has a private copy, so one that does not answer costs a day, not
a market. The years before a live source begins were read once from our own warehouse and stay in the private bank.
What it writes: data/market-cycle.json, one document a market under data/market-cycle/a/, and data/market-cycle/history.json (one short
row a day, so the calls made from now on can be graded). How the numbers are made is told in mc_core.py."""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
try:  # our own addresses answer only a caller with the service pass
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001
    pass
import gzip
import json
import os
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import mc_build as B
import mc_catalog as K
import mc_core as C
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE, VERSION = "justhodl-market-cycle", "1.0.2"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC, ONE, HIST = "data/market-cycle.json", "data/market-cycle/a/%s.json", "data/market-cycle/history.json"
BANK = "market-cycle-bank/v1/"                                   # outside data/: closes are never handed out
RETURNS = "asset-returns-bank/%s.json.gz"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36", "Accept-Encoding": "gzip"}
FRED = "https://api.stlouisfed.org/fred/series/observations?file_type=json&series_id=%s&observation_start=1900-01-01&api_key=%s"
YAHOO = "https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=-1500000000&period2=%d&interval=1d"
FMP = "https://financialmodelingprep.com/stable/historical-price-eod/dividend-adjusted?symbol=%s&from=%s%s&apikey=%s"
SPANS = (("1980-01-01", "1989-12-31"), ("1990-01-01", "2001-12-31"), ("2002-01-01", "2013-12-31"), ("2014-01-01", None))
STALE = 12                                                       # days without a new close before a market's reading is marked old


def client():
    import boto3
    return boto3.client("s3")


def get_json(s3, key):
    try:
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    except Exception:  # noqa: BLE001
        return None


def put_json(s3, key, doc, public=True):
    b = gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), 6)
    kw = {"ContentType": "application/json" if public else "application/gzip", "CacheControl": "max-age=600"}
    if public:
        kw["ContentEncoding"] = "gzip"
    s3.put_object(Bucket=BUCKET, Key=key, Body=b, **kw)
    return len(b)


def http(url, timeout=60, tries=3):
    err = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as x:
                b = x.read()
                return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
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
    """the exchange's own date of a bar. Many bars are stamped at the exchange's midnight, so today's distance from UTC would put every
    bar of the other half of the year, summer or winter time, on the day before."""
    try:
        from zoneinfo import ZoneInfo
        return (datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=t)).astimezone(ZoneInfo(zone)).date().isoformat()
    except Exception:  # noqa: BLE001 - no time zone table: an hour's grace does the same for bars stamped at midnight
        return day_of(t, off + 3600)


class Sources:
    def __init__(self, s3, now):
        self.s3, self.now, self.notes, self.keys = s3, now, {}, {}
        # a session still running is not a close: 21:10 UTC is after the US close in summer and in winter
        done = (now.hour, now.minute) >= (21, 10)
        self.last = (now if done else now - timedelta(days=1)).date().isoformat()

    def key(self, name):
        if name not in self.keys:
            from managed_secret import managed_secret
            self.keys[name] = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",)) if name == "fred" else managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        return self.keys[name]

    def fred(self, sid):
        return [(x["date"], float(x["value"])) for x in http(FRED % (sid, self.key("fred")))["observations"] if x["value"] not in (".", "")]

    def yahoo(self, sym):
        x = http(YAHOO % (urllib.parse.quote(sym), time.time() + 86400))["chart"]["result"][0]
        off, zone, c = x["meta"].get("gmtoffset") or 0, x["meta"].get("exchangeTimezoneName") or "", x["indicators"]["quote"][0]["close"]
        return sorted({session(t, zone, off): p for t, p in zip(x["timestamp"], c) if p}.items())

    def adj(self, sym):
        out = {}
        for a, b in SPANS:
            for x in http(FMP % (sym, a, "&to=" + b if b else "", self.key("fmp"))) or []:
                if x.get("adjClose"):
                    out[x["date"]] = float(x["adjClose"])
        return sorted(out.items())

    def bank(self, sym):
        d = get_json(self.s3, RETURNS % urllib.parse.quote(sym, safe="")) or {}
        return [(a, float(b)) for a, b in d.get("rows") or [] if b]

    def own(self, path):
        o, out = http(PROXY + path, timeout=90), {}
        for b in o.get("bars") or o.get("obs") or []:
            t, v = (b[0], b[-1]) if isinstance(b, (list, tuple)) else (b.get("time", b.get("t", b.get("date"))), b.get("close", b.get("c", b.get("value", b.get("v")))))
            if v:
                out[day_of(t)] = float(v)
        return sorted(out.items())

    def read(self, what):
        kind, sid = what.split(":", 1)
        inv, sid = sid.startswith("1/"), sid[2:] if sid.startswith("1/") else sid
        if kind == "par":
            rows = C.par_index([self.kept("par-" + x, lambda x=x: self.fred(x)) for x in sid.split("+")], 10 if sid == "DGS10" else 20)
        else:
            rows = {"yahoo": self.yahoo, "fred": self.fred, "adj": self.adj, "bank": self.bank, "series": lambda x: self.own("/series?id=" + urllib.parse.quote(x)),
                    "ohlc": lambda x: self.own("/yf-ohlc?symbol=%s&range=max&interval=1d" % urllib.parse.quote(x))}[kind](sid)
        return [(d, 1 / v if inv else v) for d, v in rows if v and v > 0 and d <= self.last]

    def kept(self, name, make, once=False):
        """today's answer, and before it the years a source has stopped serving, from the copy; `once`: asked only until it is in the bank"""
        key = BANK + name + ".json.gz"
        old = get_json(self.s3, key) or {}
        have = [tuple(x) for x in old.get("rows") or []]
        if once and have:
            return have
        try:
            new = make()
            if len(new) < 200 and len(new) < .5 * len(have):
                raise ValueError("%d closes" % len(new))
            new = sorted(new)                                     # inside its own span only the new answer counts: a corrected date or a payout leaves no old row behind
            rows = [x for x in have if x[0] < new[0][0]] + new
            put_json(self.s3, key, {"on": self.now.date().isoformat(), "rows": rows}, public=False)
            return rows
        except Exception as ex:  # noqa: BLE001
            self.notes[name] = "not read today (%s)%s" % (str(ex)[:80], ", copy of %s used" % old["on"] if have else "")
            return have

    def market(self, a):
        mid, name, group, pool, fall, live, old, until, about = a
        # the asset-returns bank and the Treasury yields are kept under their own names already
        rows = self.read(live) if live.split(":")[0] in ("bank", "par") else self.kept("live-" + mid, lambda: self.read(live))
        if len(rows) < 200:                                       # never a market that seems to end where the older source does
            self.notes[mid] = "left out today (no closes from its live source)"
            return None
        before = self.kept("before-" + mid, lambda: self.read(old), once=True) if old else None
        rows = [(d, v) for d, v in B.join(rows, before, until) if d >= K.START.get(mid, "")]
        rows, held = B.settle(rows, fall)
        if held:
            self.notes[mid] = "the close of %s waits for a second one: it moved more than usual" % held[0]
        return C.Market(mid, name, group, pool, fall, rows, about) if len(rows) > 500 else None


def run(event, now, s3=None):
    t0, s3 = time.time(), s3 or client()
    src = Sources(s3, now)
    src.key("fred"), src.key("fmp")

    def make(a):
        try:
            return src.market(a)
        except Exception as ex:  # noqa: BLE001
            src.notes[a[0]] = "left out today (%s)" % type(ex).__name__
            return None
    with ThreadPoolExecutor(6) as pool:
        got = list(pool.map(make, K.ASSETS))
    t1 = time.time()
    markets = [m for m in got if m and m.phases]
    if not markets or markets[0].id != "SPX":
        raise RuntimeError("no S&P 500; the last page stays")
    if len(markets) < .8 * len(K.ASSETS):
        raise RuntimeError("only %d of %d markets; the last page stays" % (len(markets), len(K.ASSETS)))
    old = {m.id: m.days[-1] for m in markets if (now.date() - datetime.fromisoformat(m.days[-1]).date()).days > STALE}
    doc, ones = B.build(markets)
    before = get_json(s3, HIST) or {"rows": []}
    now_row = [doc["as_of"], [[x["id"], int(x["state"] == "bull"), x["in"], x["q"][1], x["q"][2], x["q"][3]] for x in doc["rows"]]]
    prev = next((x for x in reversed(before["rows"]) if x[0] < doc["as_of"]), None)
    was = {x[0]: x[1] for x in prev[1]} if prev else {}
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), **doc,
           "turned": [x[0] for x in now_row[1] if x[0] in was and was[x[0]] != x[1]], "old": old, "notes": src.notes,
           "missing": [a[0] for a, m in zip(K.ASSETS, got) if not m],
           "sources": ["Yahoo Finance (stock indexes, futures, dollar index)", "FRED (Treasury yields, ICE BofA company bond indexes, crude oil and currencies before 1990)", "Financial Modeling Prep (funds with dividends, metals, currencies, coins)"]}
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(lambda kv: put_json(s3, ONE % kv[0], kv[1]), ones.items()))
    size = put_json(s3, DOC, doc)
    before["rows"] = [x for x in before["rows"] if x[0] != doc["as_of"]][-2500:] + [now_row]
    put_json(s3, HIST, before)
    spx = doc["rows"][0]
    return {"ok": True, "as_of": doc["as_of"], "markets": len(markets), "bull": sum(x["state"] == "bull" for x in doc["rows"]), "spx": {k: spx[k] for k in ("state", "since", "age", "from_ext", "in", "q", "until", "flip")},
            "looks": doc["looks"], "turned": doc["turned"], "old": old, "notes": src.notes, "bytes": size, "read_s": round(t1 - t0, 1), "seconds": round(time.time() - t0, 1)}


def lambda_handler(event, context):
    try:
        out = run(event, datetime.now(timezone.utc))
    except Exception:
        print(traceback.format_exc()[-1500:])
        raise
    print(json.dumps(out, default=str)[:6000])
    return out
