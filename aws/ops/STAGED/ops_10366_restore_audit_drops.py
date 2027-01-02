"""ops 10366 - put back 65 of the 66 rows ops 10365 took out.  Its name check was too strict: Yahoo's search gives no name
(or an unrelated fund's name) for most exact index codes, and TradingView's search gave no name for others; looked at
row by row, only EURONEXT:BANK is a different index (Yahoo's ^BANK is the Nasdaq Bank index), so it stays out.  Re-adds
the ops 10361 entries, reads each back, backs up the map first."""
import json
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    import boto3
    import importlib.util as iu
    from ops_report import report

    def load(n, rel):
        s = iu.spec_from_file_location(n, ROOT / rel)
        m = iu.module_from_spec(s)
        s.loader.exec_module(m)
        return m
    P = load("p", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    W = load("w", "aws/ops/STAGED/ops_10361_wire_real_name_matches.py")
    w61 = P.unpack(ROOT / "aws/ops/reports/latest/ops_10361_wire_real_name_matches.md", "w61")
    a65 = P.unpack(ROOT / "aws/ops/reports/latest/ops_10365_audit_code_matches.md", "a65")
    back = sorted(t for t, v in a65.items() if not v["keep"] and t != "EURONEXT:BANK")
    s3 = boto3.client("s3")
    with report("ops_10366_restore_audit_drops") as r:
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-10366-%s.json" % time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()), Body=json.dumps(cur).encode())
        for t in back:
            cur.setdefault("map", {})[t] = w61["new"][t]
        cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        time.sleep(30)
        bad = []
        for t in back:
            good, msg = W.series(P.PROXY, t, 1 if w61["new"][t].get("accum") else 8)
            r.log("%s %-22s %s" % ("ok" if good else "NOCHT", t, msg[:90]))
            if not good:
                bad.append(t)
            time.sleep(0.4)
        if bad:
            cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
            for t in bad:
                cur["map"].pop(t, None)
            s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        r.kv(restored=len(back), answering=len(back) - len(bad), removed_again=len(bad))
        r.ok("%d rows back" % (len(back) - len(bad)))


if __name__ == "__main__":
    main()
