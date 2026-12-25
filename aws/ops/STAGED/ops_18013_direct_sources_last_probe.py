#!/usr/bin/env python3
"""ops 18013 - a last read-only look at the few live FRED series no publisher file matched yet: the Treasury's debt by holder, the
BIS files, goods trade and new-home prices. Prints public figures only."""
from pathlib import Path
import gzip
import io
import json
import sys
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts" / "direct_sources"))
IDS = "FYGFDPUN FDHBFRBN FDHBFIN FDHBPIN BOPGTB MSPUS POP TDSP RBUSBIS NBUSBIS RNUSBIS NNUSBIS CRDQCNAPABIS QUSPAM770A QCNPAM770A PCETRIM12M159SFRBDAL IIPUSNETIQ IEABC".split()


def main():
    import boto3
    import match as M
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_18013_direct_sources_last_probe") as r:
        fred = json.loads(gzip.decompress(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/warm/fred-direct/_fred_now.json.gz")["Body"].read()))
        for k in IDS:
            o = fred.get(k) or []
            r.lines.append("FRED %s: %d from %s; %s" % (k, len(o), o[:1], o[-5:]))

        def get(u, n=None):
            with urllib.request.urlopen(urllib.request.Request(u, headers=M.UA), timeout=200) as x:
                return x.read(n) if n else x.read()
        try:
            d = json.loads(get(M.EXTRA["ust:debt"][1]))["data"]
            q = {}
            for x in d:
                q[(x["record_date"][:4], (int(x["record_date"][5:7]) - 1) // 3)] = x
            r.lines.append("debt to the penny, quarter ends: %s" % [(x["record_date"], x["debt_held_public_amt"], x["intragov_hold_amt"]) for k, x in sorted(q.items())[-8:]])
        except Exception as e:  # noqa: BLE001
            r.lines.append("debt: %r" % e)
        try:
            d = json.loads(get(M.FD + "v1/accounting/tb/ofs2_estimated_ownership_treasury_securities?page[size]=10000&sort=-record_date"))["data"]
            r.lines.append("OFS-2: %d rows, issues %s, owners %s" % (len(d), sorted({x["record_date"] for x in d})[:3], sorted({x["securities_owner"] for x in d})))
            r.lines.append("OFS-2 newest: %s" % [(x["end_of_month"], x["securities_owner"], x["securities_bil_amt"]) for x in d if "Foreign" in x["securities_owner"] or "Priv" in x["securities_owner"]][:30])
        except Exception as e:  # noqa: BLE001
            r.lines.append("OFS-2: %r" % e)
        for u in ("https://data.bis.org/static/bulk/WS_EER_csv_flat.zip", "https://data.bis.org/static/bulk/WS_EER_csv_col.zip", "https://data.bis.org/static/bulk/WS_TC_csv_col.zip", "https://stats.bis.org/api/v1/data/WS_EER/M.R.B.US/all?format=csv"):
            try:
                b = get(u)
                if b[:2] == b"PK":
                    z = zipfile.ZipFile(io.BytesIO(b))
                    n = z.namelist()[0]
                    with z.open(n) as f:
                        t = f.read(1500).decode("utf-8", "replace")
                    r.lines.append("%s: %d kB, %s, %d kB open: %s" % (u, len(b) // 1000, z.namelist(), z.getinfo(n).file_size // 1000, t))
                else:
                    r.lines.append("%s: %d kB: %r" % (u, len(b) // 1000, b[:600]))
            except Exception as e:  # noqa: BLE001
                r.lines.append("%s: %r" % (u, e))


if __name__ == "__main__":
    main()
