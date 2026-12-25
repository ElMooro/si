"""ops 17252 - Khalid, 2026-12-25: "Yes, replace the pass".  Step 1: a new service secret is kept beside the one in use and the bucket answers the words of
both; nothing uses the new one yet (aws/ops/checks/service_secret.py, docs/ops/SIGN_IN_DOOR.md).  Also who holds the secret.  Sealed; public: counts only."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))


def main():
    import door_bucket
    import service_secret as s
    from ops_report import report
    import sealed_report
    out, c = {}, s.clients()
    with report("ops_17252_second_secret_beside_the_first") as r:
        r.heading("ops 17252 - a new service secret beside the one in use")
        names, setting = s.holders(c)
        first = s.value(c["ssm"])
        same = sum(c["lambda"].get_function_configuration(FunctionName=n)["Environment"]["Variables"][s.SETTING] == first for n in setting)
        out.update(engines=names, setting=sorted(setting), setting_same=same, mode=c["ssm"].get_parameter(Name="/justhodl/door/mode")["Parameter"]["Value"], older_versions=bool(s.earlier(c["ssm"])))
        out["devices"] = []
        for k in s.kv_keys("door:device:"):
            d = json.loads(s.kv(k))
            out["devices"].append({**{x: d.get(x) for x in ("name", "at", "by", "ep", "until", "got")}, "mark": k.split(":")[-1][:12]})
        out["counts_before"] = len(s.kv_keys("door:second:"))
        out["bucket"] = s.add(c) if not door_bucket.second(c["ssm"]) else "a second was there already"
        policy = json.loads(c["s3"].get_bucket_policy(Bucket=door_bucket.BUCKET)["Policy"])
        out["words"] = [len(w) if isinstance(w, list) else 1 for w in [x.get("Condition", {}).get("StringEquals", {}).get("aws:Referer") for x in policy["Statement"] if x.get("Sid") == door_bucket.SID]]
        ok = s.value(c["ssm"]) == first and bool(door_bucket.second(c["ssm"]))
        r.log("engines that hold it: %d, in a setting: %d (%d the same); the bucket %s; first unchanged and second kept: %s" % (len(names), len(setting), same, out["bucket"], ok))
        r.section("details (sealed)")
        for line in sealed_report.seal(json.dumps(out)).splitlines():
            r.log(line)
        return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
