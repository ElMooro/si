"""ops 8055 - read-only: did massive_standin 1.9.0 (Sharadar backup for a missing whole-market day) reach every engine
that carries massive_standin.py, and is the Sharadar bank still refreshed daily?  Reads function code packages and two
status documents; changes nothing, runs no engine, asks no provider.  Prints counts and names only.
"""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import io
import json
import re
import sys
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
VER = re.compile(rb'^VERSION = "([0-9.]+)"', re.M)


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_8055_standin_backup_reach") as r:
        names = []
        for page in lam.get_paginator("list_functions").paginate():
            names += [f["FunctionName"] for f in page["Functions"] if f["FunctionName"].startswith("justhodl")]

        def look(fn):
            try:
                loc = lam.get_function(FunctionName=fn)["Code"]["Location"]
                z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(loc, timeout=60).read()))
                hit = [n for n in z.namelist() if n.endswith("massive_standin.py")]
                if not hit:
                    return fn, None
                m = VER.search(z.read(hit[0]))
                return fn, m.group(1).decode() if m else "?"
            except Exception as e:  # noqa: BLE001
                return fn, "error " + type(e).__name__
        with ThreadPoolExecutor(12) as ex:
            got = list(ex.map(look, names))
        carry = {fn: v for fn, v in got if v}
        by = {}
        for fn, v in carry.items():
            by.setdefault(v, []).append(fn)
        r.kv(functions=len(names), carry_standin=len(carry), **{"v" + k: len(v) for k, v in by.items()})
        for v, fns in sorted(by.items()):
            if v != "1.9.0":
                r.log("%s: %s" % (v, ", ".join(sorted(fns))))
        for key in ("data/sharadar.json", "data/sharadar-coverage.json"):
            try:
                o = s3.get_object(Bucket="justhodl-dashboard-live", Key=key)
                d = json.loads(o["Body"].read())
                r.log("%s written %s version %s access %s stocks_last_day %s errors %s" % (
                    key, o["LastModified"].isoformat()[:16], d.get("version"), d.get("access"), d.get("stocks_last_day"),
                    json.dumps(d.get("errors"))[:200] if isinstance(d, dict) else ""))
            except Exception as e:  # noqa: BLE001
                r.log("%s unreadable %s" % (key, type(e).__name__))
        r.ok("checked")


if __name__ == "__main__":
    main()
