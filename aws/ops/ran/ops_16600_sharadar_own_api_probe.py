"""ops 16600 (Nasdaq data task, Khalid Dec 24 00:10 UTC): is the 32-character key saved on Dec 15 the key of Sharadar's
OWN service?  His Dec 15 receipt is from sharadar.com (Sharadar Bundle, full history), whose API is
api.sharadar.com/v1.0/data/<table>; the key was only ever tried at Nasdaq Data Link, which answered 429.

One spaced call at a time (2 s), stops at the first 401/403/429.  If the key opens a paid name, it is saved under its
own parameter /justhodl/sharadar/api-key (the Nasdaq parameter is not touched).  Then for each of the 14 tables:
columns, first and last date, bulk file size.  Never prints the key or a licensed figure."""
import json
import pathlib
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
OLD = "/justhodl/nasdaq-datalink/api-key"
NEW = "/justhodl/sharadar/api-key"
API = "https://api.sharadar.com/v1.0/data/"
TABLES = ("descriptions", "tickers", "sp500", "actions", "events", "stocks", "funds", "metrics", "daily", "fundamentals",
          "insiders", "holdings", "holdings_ticker", "holdings_investor")
NODATE = ("descriptions", "tickers")


class Stop(Exception):
    pass


def get(key, table, **q):
    time.sleep(2)
    q.setdefault("format", "json")
    url = API + table + "?" + urllib.parse.urlencode(q)
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={
                "x-api-key": key, "User-Agent": "sharadar-bank/2.0", "Accept": "application/json"}), timeout=90) as h:
            raw, st, hd = h.read(), h.status, dict(h.headers)
    except urllib.error.HTTPError as e:
        raw, st, hd = e.read(), e.code, dict(e.headers)
    if st in (401, 403, 429):
        raise Stop("%s HTTP %s %s" % (table, st, raw[:200].decode("utf-8", "replace").replace(key, "<KEY>")))
    return st, raw, hd


def main():
    import boto3
    from ops_report import report
    ssm = boto3.client("ssm", region_name="us-east-1")
    with report("ops_16600_sharadar_own_api_probe") as r:
        hist = ssm.get_parameter_history(Name=OLD, WithDecryption=True, MaxResults=50)["Parameters"]
        v2 = [h["Value"].strip() for h in hist if h.get("Version") == 2]
        if not v2 or len(v2[0]) != 32:
            r.fail("version 2 not found")
            return
        key = v2[0]
        try:
            st, raw, hd = get(key, "stocks", ticker="NVDA,F", limit=2)   # F is not in the free Dow sample
            doc = json.loads(raw)
            rows = doc.get("data") or []
            r.log("first call: HTTP %s, %d rows, tickers %s, newest %s, reply keys %s, headers %s" % (
                st, len(rows), sorted({x.get("ticker") for x in rows}), max([x.get("date") or "" for x in rows] or [""]),
                sorted(doc), sorted(k for k in hd if "limit" in k.lower() or "rate" in k.lower())))
            st, raw, _ = get(key, "stocks", ticker="F", limit=1)
            paid = bool((json.loads(raw).get("data") or []))
            r.kv(paid_name_opens=paid)
            if not paid:
                r.warn("the key answers but does not open a name outside the sample; nothing saved")
                return
            try:
                ssm.get_parameter(Name=NEW)
                r.log("%s already there" % NEW)
            except ssm.exceptions.ParameterNotFound:
                ssm.put_parameter(Name=NEW, Value=key, Type="SecureString",
                                  Description="Khalid's Sharadar Bundle key (sharadar.com, api.sharadar.com)")
                r.ok("saved under %s" % NEW)
            for t in TABLES:
                q = {} if t in NODATE else {"from": "1990-01-01"}
                st, raw, _ = get(key, t, limit=1, **q)
                if st != 200:
                    r.warn("%s HTTP %s %s" % (t, st, raw[:160].decode("utf-8", "replace")))
                    continue
                d = json.loads(raw).get("data") or []
                last = (d[0].get("date") if d else None)
                cols = list(d[0]) if d else []
                first = None
                if t not in NODATE:
                    st, raw, _ = get(key, t, limit=1, sort="date.asc", **q)
                    x = (json.loads(raw).get("data") or []) if st == 200 else []
                    first = x[0].get("date") if x else "HTTP %s" % st
                st, raw, _ = get(key, t, status="True")
                r.log("%s: first %s, last %s, bulk %s %s" % (t, first, last, st, raw[:260].decode("utf-8", "replace")))
                r.log("   columns: %s" % ", ".join(cols))
            r.ok("all tables asked")
        except Stop as e:
            r.warn("stopped: %s" % e)


if __name__ == "__main__":
    main()
