#!/usr/bin/env python3
"""ops 7246 - read only, re-runnable: the dealers layer against the New York Fed's own service, week by week.

ops 7244 found the desk's "All four classes" equal to the OFR's copy (NYPD-PD_AFtD_TOT-A / AFtR_TOT-A, the series
the Short-term Funding Monitor's chart 29 draws) on 599 and 602 of 620 weeks. Before anything is said about the
other weeks, this op asks the New York Fed's service for the twelve present series (two requests) and reads:

  1. every week and every class since 2013-04-03: the desk's document against the service today;
  2. the weeks where the desk and the OFR's copy differ: the service's figure beside both, so it is plain which of
     the two is the New York Fed's figure now;
  3. how old the OFR copy in the warehouse is.
Nothing is written to the bucket; no engine is invoked.
"""
from pathlib import Path
import gzip
import json
import re
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7246_dealer_fails_against_the_service"
BUCKET = "justhodl-dashboard-live"
AGENT = "JustHodl-ops/7246 (research; +https://justhodl.ai)"
SERVICE = "https://markets.newyorkfed.org/api/pd/get/%s.json"
PRESENT = {"USTET": "treasury", "UST": "treasury", "FGEM": "agency", "FGM": "mbs", "CS": "corporate", "OM": "corporate"}
SIDES = (("TD", "deliver"), ("TR", "receive"))
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|key=|secret=|password=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{40,}\b"), "<long token>"),
         (re.compile(r"\b\d{12}\b"), "<account>")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text.replace("\n", " ").strip()


def ask(url, timeout=120):
    req = urllib.request.Request(url, headers={"User-Agent": AGENT, "Accept": "application/json", "Accept-Encoding": "gzip"})
    with urllib.request.urlopen(req, timeout=timeout) as res:
        raw = res.read()
        if (res.headers.get("Content-Encoding") or "").lower() == "gzip":
            raw = gzip.decompress(raw)
    return json.loads(raw)


def amount(v):
    try:
        return int(str(v).replace(",", "").strip())
    except Exception:  # noqa: BLE001
        return None


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7246 - the dealers layer against the New York Fed's service (read only)")
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/fails-to-deliver/dealers.json")["Body"].read())
        weeks, cols = doc["weeks"], doc["cols"]
        r.log("the desk's document: %d weeks to %s, generated %s" % (len(weeks), weeks[-1], str(doc.get("generated_at"))[:19]))

        r.section("1. every week and class since 2013-04-03 against the service today")
        service = {}
        for code, side in SIDES:
            ids = ["PDF%s-%s" % (code, k) for k in PRESENT]
            body = ask(SERVICE % "_".join(ids))
            rows = ((body.get("pd") or {}).get("timeseries")) or []
            r.log("asked for %s: %s rows" % (", ".join(ids), format(len(rows), ",")))
            for row in rows:
                k = str(row.get("keyid") or "")
                v = amount(row.get("value"))
                d = str(row.get("asofdate") or "")[:10]
                cls = PRESENT.get(k.split("-")[-1])
                if cls is None or v is None or not d:
                    continue
                slot = service.setdefault(d, {})
                slot.setdefault((cls, side), []).append(v)
        want = {"treasury": 2, "agency": 1, "mbs": 1, "corporate": 2}
        totals = {}
        for d, slot in service.items():
            for (cls, side), vals in slot.items():
                if len(vals) == want[cls]:
                    totals[(d, cls, side)] = sum(vals)
        r.log("the service's weeks: %d (%s .. %s)" % (len(service), min(service), max(service)))
        mine = {}
        for i, d in enumerate(weeks):
            if d < "2013-04-03":
                continue
            for cls in want:
                for _, side in SIDES:
                    v = cols["%s.%s" % (cls, side)][i]
                    if v is not None:
                        mine[(d, cls, side)] = v
        both = sorted(set(mine) & set(totals))
        apart = [k for k in both if mine[k] != totals[k]]
        only_mine = sorted(set(mine) - set(totals))
        only_service = sorted(k for k in set(totals) - set(mine) if k[0] <= weeks[-1])
        (r.ok if not apart and not only_mine else r.fail)("the desk's figures equal the service's on %s of %s class-side-weeks; %d only here, %d only at the service up to the desk's newest week" % (
            format(len(both) - len(apart), ","), format(len(both), ","), len(only_mine), len(only_service)))
        for k in apart[:12]:
            r.log("    apart: %s %s %s here %s, the service %s" % (k[0], k[1], k[2], format(mine[k], ","), format(totals[k], ",")))
        newer = sorted({k[0] for k in totals if k[0] > weeks[-1]})
        r.log("weeks the service has that the desk does not yet: %s" % (newer or "none"))

        r.section("2. the weeks where the desk and the OFR's copy differ")
        for mnemonic, side in (("NYPD-PD_AFtD_TOT-A", "deliver"), ("NYPD-PD_AFtR_TOT-A", "receive")):
            obj = s3.get_object(Bucket=BUCKET, Key="data/warm/ofr/series/%s.json.gz" % mnemonic)
            kept = json.loads(gzip.decompress(obj["Body"].read()))
            ts = ((kept.get("payload") or {}).get(mnemonic) or {}).get("timeseries") or {}
            ofr = {str(x[0])[:10]: x[1] for part in ts.values() if isinstance(part, list) for x in part if isinstance(x, list) and len(x) >= 2 and x[1] is not None}
            here = dict(zip(weeks, cols["all.%s" % side]))
            diff = [d for d in sorted(ofr) if here.get(d) is not None and abs(ofr[d] - here[d] * 1e6) >= 0.5]
            svc = {d: sum(totals[(d, c, side)] for c in want) for d in diff if all((d, c, side) in totals for c in want)}
            with_service = sum(1 for d in diff if svc.get(d) == here[d])
            with_ofr = sum(1 for d in diff if d in svc and abs(svc[d] * 1e6 - ofr[d]) < 0.5)
            r.log("%s (%s): stored %s; newest date %s; %d weeks apart from the desk - on %d of them the service today says what the desk says, on %d what the OFR's copy says" % (
                mnemonic, side, str(obj.get("LastModified"))[:19], max(ofr) if ofr else None, len(diff), with_service, with_ofr))
            for d in diff:
                r.log("    %s  the service %s | the desk %s | the OFR's copy %s" % (d, format(svc[d], ",") if d in svc else "-", format(here[d], ","), format(int(round(ofr[d] / 1e6)), ",")))
            (r.ok if diff and with_service == len(diff) else r.warn)("%s: on every week where the two differ the desk carries the New York Fed's figure of today" % side
                                                                    if with_service == len(diff) else "%s: %d of the %d differing weeks are not the service's figure either" % (side, len(diff) - with_service, len(diff)))


if __name__ == "__main__":
    main()
