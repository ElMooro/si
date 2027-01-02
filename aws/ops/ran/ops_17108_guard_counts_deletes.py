"""ops 17108 - spend governor v1.7.2: 17107 proved the pick on both days but counted 306 thousand files on Dec 22 against
570 thousand real: the lines of batch deletes were skipped.  Shows the shape of those lines, deploys the fix and asks the
governor again.  Holds nothing.  UNDO: as in ops 17106."""
import json
import runpy
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

A = runpy.run_path(str(Path(__file__).with_name("ops_17106_guard_holds_the_writer.py")), run_name="ops17106")


def main():
    lam, gov = A["lam"], A["gov"]
    with report("ops_17108_guard_counts_deletes") as r:
        r.heading("ops 17108 - v1.7.2: the governor's own answer")
        # the shape of a batch delete's line, with nothing but field kinds (the report is public)
        s3, sw = A["s3"], A["sw"]
        lg = s3.get_bucket_logging(Bucket=A["LIVE"])["LoggingEnabled"]
        base = "%s%s/%s/%s/2026/12/22/2026-12-22-00-00-00-A" % (lg["TargetPrefix"], A["ACCOUNT"], A["REGION"], A["LIVE"])
        big = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=lg["TargetBucket"], Prefix=base):
            big += [(o["Size"], o["Key"]) for o in page.get("Contents", [])]
        shapes = {}
        for _size, key in sorted(big, reverse=True)[:200]:
            for line in s3.get_object(Bucket=lg["TargetBucket"], Key=key)["Body"].read().decode("utf-8", "replace").splitlines():
                if "BATCH.DELETE" in line:
                    rest = line.split("BATCH.DELETE", 1)[1].split(" ")
                    k = " ".join([rest[0], "(key)"] + [x if x in ("-", "200", "204") else "quoted" if x.startswith('"') else "other" for x in rest[2:7]] + ["read=%s" % bool(list(sw.parse(line)))])
                    shapes[k] = shapes.get(k, 0) + 1
        r.log("batch delete lines by shape: %s" % json.dumps(shapes))
        while not 12 <= datetime.now(timezone.utc).minute <= 50:      # clear of the hourly tick at :07
            time.sleep(20)
        lam.update_function_code(FunctionName=A["FN"], ZipFile=A["build_zip"](A["SRC"]))
        lam.get_waiter("function_updated_v2").wait(FunctionName=A["FN"])
        st = gov({"action": "status"})
        t = gov({"action": "storage_selftest"})
        r.log("governor %s, stage %s; storage_selftest ok=%s, access log %s" % (st.get("version"), st.get("stage"), t.get("ok"), t.get("writers_log")))
        ok = st.get("version") == "1.7.2" and t.get("ok") and t.get("writers_log") == "readable"
        for day in ("2026-12-22", "2026-12-23"):
            w = gov({"action": "storage_writers", "day": day, "n": 1}, tail=True)
            r.log("%s: how=%s, would hold %s; the old rule: %s; read %s; note %s; %s" % (day, w["how"], w["names"], w["cost_rule"][:1], json.dumps(w.get("read")), w["note"], w["_report"]))
            A["show"](r, w["seen"])
            ok = ok and w["read"]["total_files"] > 400000 and w["how"] == "written" and w["names"] == [A["EXPECT"]]
        dry = gov({"action": "storage_check", "dry": True})
        r.log("storage_check (dry): %s" % json.dumps(dry.get("assessment"))[:300])
        held = [k for k in (gov({"action": "caps"}).get("held") or [])]
        r.log("held engines: %s" % json.dumps(held, default=str)[:400])
        r.kv(version=st.get("version"), ok=bool(ok))
        if not ok:
            r.fail("the governor's own answer is not the known one")
            raise SystemExit(1)
        r.ok("the governor itself names the engine that wrote the files on both days; nothing was held by this run")


if __name__ == "__main__":
    main()
