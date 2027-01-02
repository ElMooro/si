"""ops 10306 - probe free official daily government yield curves for the sovereign tenors on the watchlist (read-only).

TradingView's bar feed stopped in October, so TVC:DE05Y, TVC:GB02Y and other foreign tenors either error or stop in
October.  Central banks publish the same yields free: Bank of Canada (Valet), RBA table F2, Japan MOF JGB curve,
Bundesbank (SDMX, BBSIS term structure), Bank of England database.  This probe reads each candidate series' latest points
so the symdir alias lane can be pointed only at series that answer.  Khalid, 2026-12-17: "Fix and map everything so they
can show on my watchlist".
"""
from pathlib import Path
import csv
import io
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (JustHodl personal research)", "Accept": "*/*"}


def http(url, timeout=60):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as h:
            return h.status, h.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:300]
    except Exception as e:  # noqa: BLE001
        return type(e).__name__, str(e)[:200].encode()


def tv_bars_state(r):
    """Why the directory's calls to justhodl-tv-bars answer TooManyRequestsException (ops 10304: 113 names)."""
    import boto3
    from datetime import datetime, timedelta, timezone
    lam = boto3.client("lambda", region_name="us-east-1")
    for fn in ("justhodl-tv-bars", "justhodl-symdir"):
        try:
            c = lam.get_function_concurrency(FunctionName=fn)
            cfg = lam.get_function_configuration(FunctionName=fn)
            r.log("%s reserved=%s state=%s modified=%s desc=%s" % (fn, c.get("ReservedConcurrentExecutions"), cfg.get("State"),
                                                                 cfg.get("LastModified"), (cfg.get("Description") or "")[:90]))
            tags = lam.list_tags(Resource=cfg["FunctionArn"]).get("Tags") or {}
            r.log("%s tags %s" % (fn, {k: v for k, v in tags.items() if any(w in k.lower() for w in ("gov", "hold", "cap", "stop", "reason"))}))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (fn, str(e)[:200]))
    try:
        r.log("account %s" % lam.get_account_settings().get("AccountLimit"))
    except Exception as e:  # noqa: BLE001
        r.log("account: %s" % str(e)[:120])
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    for m in ("Invocations", "Throttles", "Errors"):
        try:
            pts = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=m, Dimensions=[{"Name": "FunctionName", "Value": "justhodl-tv-bars"}],
                                           StartTime=now - timedelta(days=75), EndTime=now, Period=86400 * 5, Statistics=["Sum"])["Datapoints"]
            r.log("tv-bars %s per 5 days: %s" % (m, [(p["Timestamp"].strftime("%m-%d"), int(p["Sum"])) for p in sorted(pts, key=lambda p: p["Timestamp"])]))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (m, str(e)[:120]))
    s3 = boto3.client("s3")
    for key in ("data/governor/holds.json", "data/governor/state.json", "config/governor-holds.json", "data/_governor.json"):
        try:
            body = s3.get_object(Bucket="justhodl-dashboard-live", Key=key)["Body"].read().decode("utf-8", "replace")
            i = body.find("tv-bars")
            r.log("%s: %s" % (key, body[max(0, i - 200): i + 300] if i >= 0 else "no tv-bars mention (%d bytes)" % len(body)))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (key, type(e).__name__))


def main():
    with report("ops_10306_official_curve_probe") as r:
        r.section("justhodl-tv-bars")
        tv_bars_state(r)
        r.section("Bank of Canada")
        for s in ("BD.CDN.2YR.DQ.YLD", "BD.CDN.3YR.DQ.YLD", "BD.CDN.5YR.DQ.YLD", "BD.CDN.7YR.DQ.YLD", "BD.CDN.10YR.DQ.YLD", "BD.CDN.LONG.DQ.YLD",
                  "V39065", "V80691303"):
            st, raw = http("https://www.bankofcanada.ca/valet/observations/%s/json?recent=3" % s)
            try:
                obs = json.loads(raw).get("observations") or []
                r.log("%s %s first? last %s" % (s, st, [(o.get("d"), (o.get(s) or {}).get("v")) for o in obs[-2:]]))
            except Exception:  # noqa: BLE001
                r.log("%s %s %s" % (s, st, raw[:120]))
        r.section("RBA F2")
        st, raw = http("https://www.rba.gov.au/statistics/tables/csv/f2-data.csv")
        lines = list(csv.reader(io.StringIO(raw.decode("utf-8-sig", "replace")))) if st == 200 else []
        sid = next((l for l in lines if l and l[0] == "Series ID"), [])
        titles = next((l for l in lines if l and l[0] in ("Title", "F2 CAPITAL MARKET YIELDS - GOVERNMENT BONDS - DAILY")), [])
        last = [l for l in lines if l and len(l[0]) == 11 and l[0][2] == "-"][-1:] if lines else []
        r.log("RBA %s ids %s" % (st, sid))
        r.log("RBA titles %s" % titles)
        r.log("RBA last row %s" % last)
        r.section("Japan MOF")
        st, raw = http("https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/jgbcme.csv", 90)
        lines = list(csv.reader(io.StringIO(raw.decode("latin-1", "replace")))) if st == 200 else []
        r.log("MOF %s header %s" % (st, next((l for l in lines if l and l[0] == "Date"), None)))
        r.log("MOF last %s" % (lines[-1] if lines else None))
        r.section("Bundesbank")
        for t in ("R01XX", "R02XX", "R03XX", "R05XX", "R07XX", "R10XX", "R15XX", "R20XX", "R30XX"):
            key = "BBSIS/D.I.ZST.ZI.EUR.S1311.B.A604.%s.R.A.A._Z._Z.A" % t
            st, raw = http("https://api.statistiken.bundesbank.de/rest/data/%s?format=csv&lang=en&lastNObservations=3" % key)
            txt = raw.decode("utf-8", "replace")
            rows = [l for l in txt.splitlines() if l[:4].isdigit()]
            r.log("%s %s %s" % (key, st, rows[-2:] if rows else txt[:160].replace("\n", " ")))
        r.section("Bank of England")
        for s in ("IUDSNPY", "IUDMNPY", "IUDLNPY", "IUDSNZC", "IUDMNZC", "IUDLNZC", "IUDVNZC", "IUDSOIA", "IUDBEDR"):
            st, raw = http("https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp?csv.x=yes&Datefrom=01/Nov/2026"
                           "&Dateto=now&SeriesCodes=%s&CSVF=TN&UsingCodes=Y&VPD=Y&VFD=N" % s)
            txt = raw.decode("utf-8", "replace")
            r.log("%s %s %s" % (s, st, txt.strip().splitlines()[-2:] if txt.strip() else ""))

        r.section("FRED monthly 10-year yields (OECD), no key")
        for c in ("AT", "BE", "IE", "SE", "DK", "NZ", "ZA", "TR", "ID", "PL", "CL", "CO", "RU", "FI", "NO", "CZ", "HU", "IL", "IN", "KR", "BR", "MX",
                  "CH", "NL", "PT", "GR", "SG", "HK", "TW", "TH", "MY", "PH", "VN", "PE", "NG", "EG", "SA", "CN", "SK", "SI", "LU", "IS"):
            sid = "IRLTLT01%sM156N" % c
            st, raw = http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s" % sid, 30)
            rows = raw.decode("utf-8", "replace").strip().splitlines()
            r.log("%s %s %s" % (sid, st, rows[-1:] if st == 200 else rows[:1]))
        for sid in ("DTWEXBGS", "IRLTLT01DEM156N", "IRLTLT01ITM156N"):
            st, raw = http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s" % sid, 30)
            r.log("%s %s %s" % (sid, st, raw.decode("utf-8", "replace").strip().splitlines()[-1:]))


if __name__ == "__main__":
    main()
