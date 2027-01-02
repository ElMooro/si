"""justhodl-spx-options-volume: how big today's S&P 500 options volume is, which way it leans, and what followed days like it.

Khalid, 2027-01-02: "Also huge options volume on sp500 should interpreted accordingly". It stands beside the Copp reading as context: it never opens a buy
that Copp closes (aws/shared/copp_gate.py), and the document says what each kind of spike was worth in its own test.

Reads   Cboe's published daily volumes: index options since October 2003, S&P 500 options (SPX) since July 2010, its daily page since October 2019
        asset-returns-bank/ the S&P 500's closes; the private bank spx-options-bank/v1/days.json.gz, so each past day is asked once
Writes  data/spx-options-volume.json and the private bank. Once a day, 12:10 UTC, Tuesday to Saturday. Starts nothing."""
import csv
import datetime as dt
import gzip
import io
import json
import os
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import copp_gate as G
import ov_core as O

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
BANK, KEY, VERSION = "spx-options-bank/v1/days.json.gz", "data/spx-options-volume.json", "1.0.0"
FILES = "https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/%s.csv"
DAILY = "https://cdn.cboe.com/data/us/options/market_statistics/daily/%s_daily_options"
SEAM, DAILY_FROM = "2010-07-06", "2019-10-07"
ERAS = [("2003 to 2014", "2003-01-01", "2014-12-31"), ("2015 on", "2015-01-01", "2099-12-31")]
CRISES = [("2008", "2007-10-09", "2009-03-09"), ("2019 to 2020", "2019-09-16", "2020-03-23"), ("2022", "2022-01-03", "2022-10-12")]


def http(u, tries=3):
    for i in range(tries):
        try:
            return urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0"}), timeout=30).read()
        except urllib.error.HTTPError as e:
            if e.code in (403, 404):                              # a holiday, or a day that isn't out yet
                return None
        except Exception:  # noqa: BLE001
            pass
        time.sleep(1 + 2 * i)
    raise RuntimeError("no answer: " + u.split("/")[-1])


def table(name, call, put):
    out = {}
    for r in csv.reader(io.StringIO(http(FILES % name).decode("latin-1"))):
        try:
            m, d, y = r[0].strip().split("/")
            out["%s-%02d-%02d" % (y, int(m), int(d))] = (int(r[call]), int(r[put]))
        except (ValueError, IndexError):
            pass
    return out


def one_day(day):
    b = http(DAILY % day)
    if not b:
        return None
    for name, rows in json.loads(b).items():
        if name.startswith("SPX"):
            v = next((r for r in rows if r.get("name") == "VOLUME"), None)
            return (int(v["call"]), int(v["put"])) if v and v.get("call") and v.get("put") else None
    return None


def seed():
    """the years before the daily pages: index options until S&P 500 options have their own list (SPX is most of them), two series that are never mixed"""
    a, b = table("indexpcarchive", 1, 2), table("spxpc", 3, 2)
    return [[d, *a[d], "i"] for d in sorted(a) if d < "2010-10-01"], [[d, *b[d], "s"] for d in sorted(b) if SEAM <= d < DAILY_FROM]


def grow(bank, today, budget=150):
    """asks for every weekday the bank doesn't know yet"""
    t0, have = time.time(), {r[0] for r in bank["spx"]} | set(bank["closed"])
    d, want = dt.date.fromisoformat(DAILY_FROM), []
    while d.isoformat() < today:
        if d.weekday() < 5 and d.isoformat() not in have:
            want.append(d.isoformat())
        d += dt.timedelta(1)
    for i in range(0, len(want), 60):
        if time.time() - t0 > budget:
            break
        with ThreadPoolExecutor(4) as ex:
            for day, v in zip(want[i:i + 60], ex.map(one_day, want[i:i + 60])):
                if v:
                    bank["spx"].append([day, v[0], v[1], "s"])
                elif (dt.date.fromisoformat(today) - dt.date.fromisoformat(day)).days > 6:
                    bank["closed"].append(day)
    bank["spx"].sort()
    return len(want)


def days_of(bank):
    """one list in order: index options until the S&P 500's own series has its 60 days of normal behind it. The days of overlap stand in the list
    as the newer series' past only (a day is measured once)"""
    s = bank["spx"]
    start = s[O.NORMAL][0]
    return [r for r in bank["index"] if r[0] < start], s, start


def words(t):
    size = "huge" if t["huge"] else "heavier than usual" if t["adj"] >= 1.15 else "lighter than usual" if t["adj"] <= 0.85 else "about normal"
    return "%s: %.1f million S&P 500 options traded, %s%% of a normal day%s. Puts were %d%% of it, %s their usual %d%%." % (
        size[0].upper() + size[1:], t["v"] / 1e6, round(t["adj"] * 100), " of its kind" if t["k"] != "plain" else "", round(t["share"] * 100), "above" if t["share"] > t["norm"] else "under", round(t["norm"] * 100))


def document(M, closes, made, state_on):
    rec = {lab: O.study(M, closes, a, b) for lab, a, b in ERAS}
    full = O.study(M, closes)
    early, late = (rec[lab] for lab, _, _ in ERAS)
    kinds = []
    for k, name in [("all", "Any huge day")] + O.KINDS:
        v = O.verdict(early[k], late[k])
        kinds.append({"id": k, "name": name, "direction": v, "n": full[k]["n"]})
    t = M[-1]
    huge = [m for m in M if m["huge"]]
    say = ("No kind of huge day has told which way the S&P 500 goes next: none beat chance in both halves of the test since 2003." if all(x["direction"] in ("no", "few") for x in kinds) else
           "Held up in both halves of the test since 2003: " + ", ".join("%s (%s)" % (x["name"], x["direction"]) for x in kinds if x["direction"] in ("up", "down")) + ".")
    tw = O.matched(M, closes)
    if tw and tw["after"] >= full["any"]["fell10"] + 5:
        say += " After a day with the S&P 500 down and heavy puts, a further fall of 10%% within three months came %d times in 100, against %d after any day. " % (tw["after"], full["any"]["fell10"])
        say += ("Days with the same fall and the same swings but ordinary volume were followed by it %d times in 100, so the fall is the warning and the volume adds nothing." if tw["twins"] >= tw["after"] - 5 else
                "Days with the same fall and the same swings but ordinary volume were followed by it only %d times in 100, so the volume is a warning of its own.") % tw["twins"]
    return {"engine": "justhodl-spx-options-volume", "version": VERSION, "generated_at": made, "day": t["d"], "today": {**t, "words": words(t), "copp": state_on(t["d"])}, "say": say, "kinds": kinds, "twins": tw,
            "huge": [[m["d"], m["adj"], m["kind"], m["move"], state_on(m["d"])] for m in huge], "line": {"from": M[-504]["d"] if len(M) > 504 else M[0]["d"], "d": [m["d"] for m in M[-504:]], "adj": [m["adj"] for m in M[-504:]], "huge": [1 if m["huge"] else 0 for m in M[-504:]]},
            "record": {"eras": rec, "whole": full, "crises": {c: O.study(M, closes, a, b) for c, a, b in CRISES}, "copp": {w: O.study(M, closes, copp=state_on, want=w) for w in "rf"}},
            "first": M[0]["d"], "days": len(M), "rule": "Huge: among the top 4 in 100 of the two years before it, and at least a quarter above the middle of the 60 sessions before it, after taking out what expiry days, month ends and holiday eves bring by themselves. Heavy puts or calls: against their own share of the last 60 sessions. Days within two weeks of each other count as one event.",
            "missing": "Cboe's free lists by index begin in October 2003, so 1998 can't be tested. Until September 2010 they count all index options together, most of them on the S&P 500.",
            "sources": [{"name": "Cboe", "url": "https://www.cboe.com/us/options/market_statistics/daily/", "note": "Daily option volume, calls and puts"}, {"name": "Yahoo Finance", "url": "https://finance.yahoo.com/", "note": "The S&P 500's closes"}]}


def raw(s3, key):
    b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def run(s3, now=None, write=True):
    t0 = time.time()
    now = now or t0
    today, made = time.strftime("%Y-%m-%d", time.gmtime(now)), time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now))
    try:
        bank = raw(s3, BANK)
    except Exception as exc:  # noqa: BLE001
        if "NoSuchKey" not in type(exc).__name__ + str(exc):
            raise
        a, b = seed()
        bank = {"index": a, "spx": b, "closed": []}
    asked = grow(bank, today)
    d = raw(s3, "asset-returns-bank/%5EGSPC.json.gz")
    closes = {x[0]: float(x[1]) for x in (d.get("px") or d["rows"]) if x[1]}
    head, own, start = days_of(bank)
    # one pass over both, so "top 4 in 100 of two years" means the same across the seam; the normal itself never mixes the two
    M = O.measure(head + own, closes, start)
    last = (dt.date.fromisoformat(today) - dt.date.fromisoformat(M[-1]["d"])).days
    if last > 6 or len(M) < 4000:
        raise RuntimeError("the newest day is %s, %d days known: the last document stays" % (M[-1]["d"], len(M)))
    c = G.copp(G.weekly(sorted(closes.items()), today))
    st = dict(zip([x for x, _ in c], G.states([v for _, v in c])))

    def state_on(day):
        """the S&P 500's Copp as it was known that day: the last finished week before it"""
        return st.get(G.monday(G.day_number(day)) - 7)
    doc = document(M, closes, made, state_on)
    doc["asked"], doc["seconds"] = asked, round(time.time() - t0, 1)
    if write:
        if asked:
            s3.put_object(Bucket=BUCKET, Key=BANK, Body=gzip.compress(json.dumps(bank, separators=(",", ":")).encode(), 6), ContentType="application/json", CacheControl="no-store")
        s3.put_object(Bucket=BUCKET, Key=KEY, Body=json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), ContentType="application/json", CacheControl="public, max-age=300")
    return doc


def lambda_handler(event=None, context=None):
    import boto3
    doc = run(boto3.client("s3", region_name="us-east-1"))
    out = {"day": doc["day"], "words": doc["today"]["words"], "huge": len(doc["huge"]), "days": doc["days"], "asked": doc["asked"], "seconds": doc["seconds"]}
    print(json.dumps(out))
    return out
