#!/usr/bin/env python3
"""ops 7652 - READ ONLY: survey the EIA v2 bank (data/warm/eia-bank/) before turning it into chartable series.

For every leaf route: its metadata (frequencies, facets, data fields), its banked page count, and the columns and
distinct facet combinations of its first and last banked page.  Writes the survey to data/library/_work/eia-survey.json.
"""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7652_eia_series_survey"
BUCKET = "justhodl-dashboard-live"
P = "data/warm/eia-bank/"


def main():
    import boto3
    from concurrent.futures import ThreadPoolExecutor
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def get(key):
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        try:
            raw = gzip.decompress(raw)
        except OSError:
            pass
        return json.loads(raw)

    with report(NAME) as r:
        r.heading("ops 7652 - EIA bank survey (read only)")
        leaves = get(P + "_catalog/leaves.json.gz")
        cat = get(P + "catalog.json")
        ls = cat.get("leaf_state") or {}
        r.log("leaves %d" % len(leaves))
        import re
        safe = lambda s: re.sub(r"[^A-Za-z0-9._=-]", "_", s)

        def one(path):
            m = leaves[path]
            f = m.get("default_frequency")
            st = ls.get(path) or {}
            out = {"path": path, "meta": m, "state": st}
            try:
                base = P + safe(path.strip("/")) + "/" + safe(f or "") + "/pages/"
                pg = get(base + "p000000.json.gz")
                rows = (pg.get("response") or pg).get("data") or []
                out["page_keys"] = list(pg.keys())[:10]
                out["cols"] = sorted({k for row in rows[:200] for k in row})
                out["sample"] = rows[:2]
                out["n0"] = len(rows)
                lastp = max(0, int(st.get("pages") or 1) - 1)
                pl = get(base + "p%06d.json.gz" % lastp)
                rl = (pl.get("response") or pl).get("data") or []
                out["last_sample"] = rl[-1:] if rl else []
                fields = set(m.get("data_fields") or [])
                skip = {"period"} | fields
                keycols = [c for c in out["cols"] if c not in skip and not c.endswith(("-name", "-description", "Name", "Description")) and c not in ("units", "unit")]
                out["keycols"] = keycols
                out["distinct_page0"] = len({tuple(str(row.get(c)) for c in keycols) for row in rows})
                out["periods_page0"] = len({row.get("period") for row in rows})
            except Exception as e:  # noqa: BLE001
                out["error"] = repr(e)[:300]
            return out

        with ThreadPoolExecutor(16) as ex:
            res = list(ex.map(one, sorted(leaves)))
        s3.put_object(Bucket=BUCKET, Key="data/library/_work/eia-survey.json", Body=json.dumps({"leaves": res}, default=str).encode(), ContentType="application/json", CacheControl="no-cache")
        for o in res:
            r.log("%s f=%s rows=%s pages=%s keycols=%s distinct0=%s periods0=%s %s" % (o["path"], o["meta"].get("default_frequency"), (o["state"] or {}).get("total"), (o["state"] or {}).get("pages"),
                  o.get("keycols"), o.get("distinct_page0"), o.get("periods_page0"), o.get("error", "")))
        r.ok("survey written to data/library/_work/eia-survey.json")


if __name__ == "__main__":
    main()
