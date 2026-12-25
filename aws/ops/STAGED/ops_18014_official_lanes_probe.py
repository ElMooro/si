#!/usr/bin/env python3
"""ops 18014 - BLS, EIA and the Labor Department refuse the new engine's plain file requests from AWS (ops 18007), so: does the
BLS bank (justhodl-bls-full, every BLS file mirrored) hold the files fresh, and what does EIA's own API answer for the nine oil,
gas and fuel series. Read-only; prints no keys."""
from pathlib import Path
import json
import sys
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
EIA = {"RWTC": ("petroleum/pri/spt", "daily"), "RBRTE": ("petroleum/pri/spt", "daily"), "EER_EPMRU_PF4_RGC_DPG": ("petroleum/pri/spt", "daily"), "RNGWHHD": ("natural-gas/pri/fut", "daily"),
       "EMM_EPMR_PTE_NUS_DPG": ("petroleum/pri/gnd", "weekly"), "EMD_EPD2D_PTE_NUS_DPG": ("petroleum/pri/gnd", "weekly")}


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_18014_official_lanes_probe") as r:
        m = json.loads((ROOT / "aws/lambdas/justhodl-direct-sources/source/ds_map.json").read_text())
        for k, f in sorted(m["files"].items()):
            if not k.startswith("bls:"):
                continue
            rel = f["url"].split("time.series/")[-1]
            try:
                h = s3.head_object(Bucket=B, Key="data/warm/bls-full/src/" + rel)
                r.lines.append("%s | %d MB | banked %s | BLS's own stamp %s" % (rel, h["ContentLength"] // 1000000, h["LastModified"].strftime("%m-%d %H:%M"), (h.get("Metadata") or {}).get("src_lm")))
            except Exception as e:  # noqa: BLE001
                r.lines.append("%s | not in the bank: %s" % (rel, type(e).__name__))
        for x in json.loads(s3.get_object(Bucket=B, Key="config/schedule-manifest.json")["Body"].read())["schedules"]:
            if any(n in x["name"] for n in ("bls-full", "dol-full", "eia-bank")):
                r.lines.append("schedule %s %s %s" % (x["name"], x.get("expr"), x.get("state")))
        for p in ("data/warm/dol-full/", "data/warm/bls-full/_state/"):
            o = s3.list_objects_v2(Bucket=B, Prefix=p, MaxKeys=200).get("Contents") or []
            r.lines.append("%s: %d objects, newest %s" % (p, len(o), sorted((x["LastModified"].strftime("%m-%d %H:%M"), x["Key"]) for x in o)[-4:]))
        key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/eia/api-key", WithDecryption=True)["Parameter"]["Value"]
        for sid, (route, fq) in list(EIA.items()) + [("RWTC", ("petroleum/pri/spt", "monthly")), ("RNGWHHD", ("natural-gas/pri/fut", "monthly"))]:
            q = urllib.parse.urlencode([("api_key", key), ("frequency", fq), ("data[0]", "value"), ("facets[series][]", sid), ("sort[0][column]", "period"), ("sort[0][direction]", "desc"), ("length", 5000)])
            try:
                with urllib.request.urlopen(urllib.request.Request("https://api.eia.gov/v2/%s/data/?%s" % (route, q), headers={"User-Agent": "Mozilla/5.0 (compatible; research data reader)"}), timeout=60) as x:
                    d = json.loads(x.read())["response"]
                r.lines.append("EIA %s %s: total %s, got %d, newest %s, oldest %s" % (sid, fq, d.get("total"), len(d["data"]), [(o["period"], o["value"]) for o in d["data"][:3]], [(o["period"], o["value"]) for o in d["data"][-1:]]))
            except Exception as e:  # noqa: BLE001
                r.lines.append("EIA %s: %s %s" % (sid, type(e).__name__, getattr(e, "code", "")))


if __name__ == "__main__":
    main()
