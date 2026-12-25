"""ops 16026 - read-only: who the sign-in lock would still refuse, counted only since the engines were repaired (Dec 25 17:52 UTC).
Same look as ops 16009. Findings sealed."""
from pathlib import Path
import datetime as dt
import importlib.util
import json
import time

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("ops_16009", HERE / "ops_16009_sign_in_lock_who_asks.py")
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
SINCE = dt.datetime(2026, 12, 25, 17, 57, tzinfo=dt.timezone.utc)
m.HOURS = (time.time() - SINCE.timestamp()) / 3600
_cf, _report = m.cf, m.report


def cf(path):
    raw = _cf(path)
    if path.startswith("/keys"):
        d = json.loads(raw)
        d["result"] = [k for k in d["result"] if ":".join(k["name"].split(":")[3:5]) >= SINCE.strftime("%Y-%m-%dT%H:%M")]
        return json.dumps(d).encode()
    return raw


m.cf = cf
m.report = lambda name: _report("ops_16026_who_asks_after_the_repairs")
if __name__ == "__main__":
    m.main()
