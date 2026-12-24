#!/usr/bin/env python3
"""ops 17501 - read-only: the Fed's repo and securities lending operations day by day since 2000, and repo rates in Britain (from
January 1996), Canada (1997) and Switzerland, for the repo engine (Khalid Dec 24 14:44 UTC). Writes nothing in AWS."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import base64
import csv
import gzip
import io
import json
import sys
from datetime import datetime

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "STAGED"))
from ops_17500_repo_lab_survey import B, get  # noqa: E402

BOE = "https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp?csv.x=yes&Datefrom=01/Jan/1975&Dateto=now&SeriesCodes=%s&CSVF=TN&UsingCodes=Y&VPD=Y&VFD=N"


def main():
    from ops_report import report
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")

    def obj(k):
        try:
            b = s3.get_object(Bucket=B, Key=k)["Body"].read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        except Exception as ex:  # noqa: BLE001
            return {"_err": str(ex)[:100]}
    out = {}
    with report("ops_17501_repo_lab_history") as r:
        ops = obj("data/warm/nyfed-markets/hist/repo_ops.json.gz")["payload"]["repo"]["operations"]
        r.log("ops %d; keys %s" % (len(ops), sorted({k for o in ops for k in o})))
        r.log(json.dumps(ops[-1])[:900])
        r.log(json.dumps(ops[len(ops) // 2])[:900])
        keep = []
        for o in ops:
            det = [[(x.get("securityType") or "")[:2], x.get("amtAccepted") or 0, x.get("percentOfferingRate"), x.get("percentAwardRate"), x.get("percentStopOutRate"), x.get("percentWeightedAverageRate")] for x in o.get("details") or []]
            keep.append([o.get("operationDate"), o.get("maturityDate"), (o.get("operationType") or "")[:3], o.get("operationMethod"), o.get("termCalenderDays"), o.get("totalAmtSubmitted"), o.get("totalAmtAccepted"), o.get("acceptedCpty"), o.get("releaseTime"), det])
        out["ops"] = keep
        d = obj("data/warm/nyfed-markets/seclending-history.json.gz")["rows"]
        out["sl"] = [[x.get("operationDate"), (x.get("operationType") or "")[:3], x.get("totalParAmtSubmitted"), x.get("totalParAmtAccepted"), x.get("totalParAmtExtended")] for x in d]
        r.log("sl %d %s" % (len(d), json.dumps(d[0])[:400]))
        p = obj("data/nyfed-primary-dealer.json")
        out["pd"] = {"financing": p.get("financing"), "groups": {k: {"history": v.get("history"), "label": v.get("label")} for k, v in (p.get("groups") or {}).items() if "repo" in k}}
        r.log("pd " + json.dumps(p.get("financing"))[:900])
        r.log("; ".join("%s %d %s" % (k, len(v["history"] or []), (v["history"] or [None])[0]) for k, v in out["pd"]["groups"].items()))
        f = obj("data/flow-dates.json")
        out["fund"] = f.get("fund") or f.get("funding")
        r.log("flow-dates keys %s; fund %s" % (list(f), json.dumps(out["fund"])[:900]))
        for code in ("IUDGR1W", "IUDGRON", "IUDGR2W", "IUDGR1M", "IUDGR2M", "IUDGR3M", "IUDGR6M", "IUDBEDR", "IUDSOIA"):
            t = get(BOE % code).decode("utf-8", "replace")
            rows = []
            for x in list(csv.reader(io.StringIO(t)))[1:]:
                try:
                    v = float(x[1])
                    rows.append([datetime.strptime(x[0], "%d %b %Y").date().isoformat(), v])
                except Exception:  # noqa: BLE001
                    pass
            r.log("BOE %s %d %s %s" % (code, len(rows), rows[:1], rows[-1:]))
            if rows and code in ("IUDGR1W", "IUDGRON", "IUDGR1M", "IUDBEDR", "IUDSOIA"):
                out.setdefault("boe", {})[code] = rows
        for s in ("AVG.INTWO", "V39079", "CORRA_TOTAL_VOLUME"):
            try:
                j = json.loads(get("https://www.bankofcanada.ca/valet/observations/%s/json?start_date=1990-01-01" % s))
                rows = [[x["d"], float(x[s]["v"])] for x in j["observations"] if (x.get(s) or {}).get("v") not in (None, "")]
                out.setdefault("boc", {})[s] = rows
                r.log("BOC %s %d %s %s" % (s, len(rows), rows[:1], rows[-1:]))
            except Exception as ex:  # noqa: BLE001
                r.log("BOC %s %r" % (s, ex))
        t = get("https://data.snb.ch/api/cube/snbgwdzid/data/csv/en?fromDate=1996-01-01").decode("utf-8", "replace")
        got = {}
        for x in csv.reader(io.StringIO(t), delimiter=";"):
            if len(x) == 3 and x[2] and x[1] in ("SARON", "LZ"):
                got.setdefault(x[1], []).append([x[0], float(x[2])])
        r.log("SNB %s" % {k: (len(v), v[0], v[-1]) for k, v in got.items()})
        for cube in ("snboffzisa", "zirepo", "zimoma"):
            t2 = get("https://data.snb.ch/api/cube/%s/data/csv/en?fromDate=1996-01" % cube, tries=1).decode("utf-8", "replace")
            r.log("SNB cube %s %d %s" % (cube, len(t2), " ".join(t2.split())[:500]))
            r.log("   dims " + get("https://data.snb.ch/api/cube/%s/dimensions/en" % cube, tries=1).decode("utf-8", "replace")[:700])
        out["snb"] = got
        raw = gzip.compress(json.dumps(out, separators=(",", ":")).encode(), 9)
        r.log("parcel %d bytes" % len(raw))
        t = base64.b64encode(raw).decode()
        r.lines += ["<!-- PARCEL"] + [t[i:i + 200] for i in range(0, len(t), 200)] + ["PARCEL-END -->"]


if __name__ == "__main__":
    main()
