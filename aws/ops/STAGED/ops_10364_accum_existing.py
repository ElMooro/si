"""ops 10364 - 49 blank rows already had a plain Yahoo alias that never served because Yahoo gives only today's value
(the plain lane needs 8 days).  Where the existing alias names the same Yahoo symbol that ops 10361 / 10363 verified,
mark it "accum" (free_lanes 2.7) so the row shows today's figure and grows; read each back; undo any that don't answer.
Backs up the alias map first."""
import json
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
SDR = {"FX_IDC:XDRBRX": "XDRBRL=X", "FX_IDC:XDRDKX": "XDRDKK=X", "FX_IDC:AUXXDR": "AUDXDR=X", "FX_IDC:SGDXDR": "SGDXDR=X"}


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
    want = {t: v["symbol"] for t, v in w61["picks"].items() if t not in w61["new"]}
    want.update(SDR)
    s3 = boto3.client("s3")
    with report("ops_10364_accum_existing") as r:
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-10364-%s.json" % time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()), Body=json.dumps(cur).encode())
        mp = cur.get("map", {})
        changed = []
        for t, sym in sorted(want.items()):
            e = mp.get(t)
            if isinstance(e, dict) and e.get("kind") == "yahoo" and str(e.get("symbol", "")).upper() == sym.upper() and not e.get("accum"):
                e["accum"] = True
                e["why"] = (e.get("why") or "") + "; accum: Yahoo gives today's value only (ops 10364)"
                changed.append(t)
            elif not (isinstance(e, dict) and e.get("accum")):
                r.log("left %s: entry %s" % (t, json.dumps(e)[:120]))
        cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        time.sleep(30)
        bad = []
        for t in changed:
            good, msg = W.series(P.PROXY, t, 1)
            if not good:
                time.sleep(20)
                good, msg = W.series(P.PROXY, t, 1)
            r.log("%s %-22s %s" % ("ok" if good else "NOCHT", t, msg[:100]))
            if not good:
                bad.append(t)
            time.sleep(0.5)
        if bad:
            cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
            for t in bad:
                cur["map"][t].pop("accum", None)
            s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        r.kv(candidates=len(want), marked=len(changed), answering=len(changed) - len(bad), undone=len(bad))
        r.ok("%d existing aliases now answer with today's value" % (len(changed) - len(bad)))


if __name__ == "__main__":
    main()
