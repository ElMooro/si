#!/usr/bin/env python3
"""ops 18016 - where the system's own EIA library keeps the oil, gas and fuel series and how fresh they are. Read-only."""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
IDS = "RWTC RBRTE EER_EPMRU_PF4_RGC_DPG RNGWHHD EMM_EPMR_PTE_NUS_DPG EMD_EPD2D_PTE_NUS_DPG".split()


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def doc(k):
        b = s3.get_object(Bucket=B, Key=k)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    with report("ops_18016_eia_library_look") as r:
        o = s3.list_objects_v2(Bucket=B, Prefix="data/library/eia/s/", Delimiter="/", MaxKeys=1000)
        pre = [p["Prefix"] for p in o.get("CommonPrefixes") or []]
        r.lines.append("%d routes: %s" % (len(pre), [p[19:] for p in pre if "pri" in p][:40]))
        for p in pre:
            if not any(w in p for w in ("pri", "spt", "gnd", "fut")):
                continue
            ks = s3.list_objects_v2(Bucket=B, Prefix=p, MaxKeys=60).get("Contents") or []
            for k in ks:
                try:
                    d = doc(k["Key"])
                except Exception:  # noqa: BLE001
                    continue
                for i, x in d.items():
                    if any(s in i.replace(":", ".").replace("|", ".").split(".") for s in IDS):
                        r.lines.append("%s | %s | %s | %s %s | %d from %s to %s | written %s" % (k["Key"], i, x.get("n"), x.get("f"), x.get("u"), len(x["o"]), x["o"][0], x["o"][-1], k["LastModified"].strftime("%m-%d %H:%M")))
        lv = doc("data/library/eia/leaves.json")
        lv = lv.get("leaves") or lv.get("routes") or lv
        for k, v in (lv.items() if isinstance(lv, dict) else [(x.get("route"), x) for x in lv]):
            if any(w in str(k) for w in ("pri/spt", "pri/gnd", "pri/fut")):
                r.lines.append("leaf %s: %s" % (k, str(v)[:300]))
        for q in ("petroleum_pri_spt", "petroleum_pri_gnd", "natural-gas_pri_fut"):
            o = s3.list_objects_v2(Bucket=B, Prefix="data/warm/eia-bank/" + q, MaxKeys=1000).get("Contents") or []
            r.lines.append("bank %s: %d objects, newest %s" % (q, len(o), sorted((x["LastModified"].strftime("%m-%d %H:%M"), x["Key"][20:], x["Size"]) for x in o)[-5:]))
        o = [x for x in s3.list_objects_v2(Bucket=B, Prefix="data/warm/eia-bank/petroleum_pri_spt/", MaxKeys=1000).get("Contents") or [] if "daily" in x["Key"]]
        if o:
            n = max(o, key=lambda x: x["LastModified"])["Key"]
            r.lines.append("%s: %s" % (n, str(doc(n))[:700]))
        st = doc("data/warm/eia-bank/_state/state.json")
        r.lines.append("bank: key %s, %s" % (st.get("key_status"), {k: v for k, v in st.items() if not isinstance(v, (dict, list))}))


if __name__ == "__main__":
    main()
