"""ops 17107 - spend governor v1.7.1: 17106 put v1.7.0 live with its rights, but inside the governor the day's log list ran
out of time and the cost rule answered.  Deploys the faster reading and asks the governor itself about Dec 22 and Dec 23.
Holds nothing.  UNDO: as in ops 17106."""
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
    with report("ops_17107_guard_holds_the_writer_live") as r:
        r.heading("ops 17107 - v1.7.1: the governor's own answer")
        while not 12 <= datetime.now(timezone.utc).minute <= 50:      # clear of the hourly tick at :07
            time.sleep(20)
        lam.update_function_code(FunctionName=A["FN"], ZipFile=A["build_zip"](A["SRC"]))
        lam.get_waiter("function_updated_v2").wait(FunctionName=A["FN"])
        st = gov({"action": "status"})
        t = gov({"action": "storage_selftest"})
        r.log("governor %s, stage %s; storage_selftest ok=%s, access log %s" % (st.get("version"), st.get("stage"), t.get("ok"), t.get("writers_log")))
        ok = st.get("version") == "1.7.1" and t.get("ok") and t.get("writers_log") == "readable"
        for day in ("2026-12-22", "2026-12-23"):
            w = gov({"action": "storage_writers", "day": day, "n": 1}, tail=True)
            r.log("%s: how=%s, would hold %s; the old rule: %s; read %s; note %s; %s" % (day, w["how"], w["names"], w["cost_rule"][:1], json.dumps(w.get("read")), w["note"], w["_report"]))
            A["show"](r, w["seen"])
            ok = ok and w["how"] == "written" and w["names"] == [A["EXPECT"]]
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
