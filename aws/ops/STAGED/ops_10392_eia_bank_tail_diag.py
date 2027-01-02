"""ops 10392 (watchlist task, read only): why JustHodl's EIA weekly copies stop on 2026-10-30.  For the weekly petroleum
routes: the bank's cursor (offset, total, complete), its pages (count, first/last period of the last three), the newest
'latest' file, and the eia-series builder's state for the route."""
import gzip
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
BANK = "data/warm/eia-bank/"
ROUTES = ["petroleum/stoc/wstk", "petroleum/sum/sndw", "petroleum/crd/crpdn", "petroleum/pri/spt", "natural-gas/stor/wkly"]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3")

    def j(key):
        try:
            b = s3.get_object(Bucket=B, Key=key)["Body"].read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        except Exception as ex:  # noqa: BLE001
            return {"_err": repr(ex)[:120]}

    with report("ops_10392_eia_bank_tail_diag") as r:
        st = j(BANK + "_state/state.json")
        cat = j(BANK + "catalog.json")
        ser = j("data/warm/eia-series/_state.json")
        r.log("bank state: runs %s phase %s last_run %s" % (st.get("runs"), st.get("phase"), json.dumps(st.get("last_run"))[:600]))
        ls_state = st.get("leaf_state") or {}
        ls_cat = cat.get("leaf_state") or {}
        r.log("leaf_state in state.json: %d, in catalog.json: %d" % (len(ls_state), len(ls_cat)))
        leaves = j(BANK + "_catalog/leaves.json.gz")
        for route in ROUTES:
            meta = (leaves or {}).get("/" + route) or (leaves or {}).get(route) or {}
            f = meta.get("default_frequency")
            r.log("== %s freq %s end %s | state %s | catalog %s | leaf result %s" % (route, f, meta.get("end"), ls_state.get("/" + route), ls_cat.get("/" + route), (cat.get("leaves") or {}).get("/" + route)))
            if not f:
                continue
            base = BANK + route.replace("/", "_") + "/" + f + "/"
            keys = []
            tok = None
            while True:
                kw = {"Bucket": B, "Prefix": base + "pages/"}
                if tok:
                    kw["ContinuationToken"] = tok
                res = s3.list_objects_v2(**kw)
                keys += [(o["Key"], o["LastModified"].isoformat()[:19], o["Size"]) for o in res.get("Contents") or []]
                if not res.get("IsTruncated"):
                    break
                tok = res["NextContinuationToken"]
            keys.sort()
            r.log("   pages %d" % len(keys))
            for k, lm, sz in keys[-3:]:
                d = j(k)
                rows = ((d.get("response") or d).get("data")) or []
                per = [x.get("period") for x in rows]
                r.log("   %s modified %s rows %d first %s last %s" % (k.rsplit("/", 1)[1], lm, len(rows), per[0] if per else None, per[-1] if per else None))
            lat = s3.list_objects_v2(Bucket=B, Prefix=base + "latest/").get("Contents") or []
            lat.sort(key=lambda o: o["Key"])
            if lat:
                d = j(lat[-1]["Key"])
                rows = ((d.get("response") or d).get("data")) or []
                r.log("   latest files %d, newest %s rows %d newest period %s total %s" % (len(lat), lat[-1]["Key"].rsplit("/", 1)[1], len(rows), rows[0].get("period") if rows else None, (d.get("response") or d).get("total")))
            r.log("   series builder: %s" % json.dumps(((ser.get("routes") or {}).get("/" + route) or (ser.get("routes") or {}).get(route)))[:400])
        r.log("leaf keys sample: %s" % list((leaves or {}).keys())[:5])
        r.ok("done")


if __name__ == "__main__":
    main()
