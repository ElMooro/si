#!/usr/bin/env python3
"""The feed's engine on this machine, on a table in memory: for the phone app's screen test (mobile/test/screens.py).
Sign-in tokens are "tok-<name>"; tok-owner is the owner. The feed's own charts come from their real sources when those answer."""
import datetime as dt
import json
import math
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock

sys.path[:0] = [str(Path(__file__).resolve().parents[1] / "source"), str(Path(__file__).resolve().parent)]
import cf_cal as K  # noqa: E402
import cf_core as C  # noqa: E402
import cf_open as O  # noqa: E402
import run_tests as T  # noqa: E402
from cf_store import Memory  # noqa: E402


def verify(token):
    n = token[4:] if token.startswith("tok-") else ""
    return {"id": "u-" + n, "email": n + "@example.com", "confirmed": True, "name": "Khalid" if n == "owner" else n.title()} if n else None


db, lock = Memory(), Lock()
floor = C.Floor(db, "screen-test", ["owner@example.com"], verify, lambda: T.FRED,
                calendar=lambda now: K.fetch("", now, lambda u: T.calendar_rows(dt.datetime.fromtimestamp(now, dt.timezone.utc).date())),
                past=lambda: {n: [[f"{2020 + i // 12}-{i % 12 + 1:02d}-10", round(m + s * math.sin(i / 3), 1), round(m + s * math.sin((i - 1) / 3), 1), round(m + s * math.sin((i - 1) / 3), 1)] for i in range(72)] for n, m, s in (("Initial Jobless Claims", 200, 30), ("Non Farm Payrolls", 60, 90), ("Unemployment Rate", 4, 0.3))})


class H(BaseHTTPRequestHandler):
    def do_POST(self):
        a = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        auth = self.headers.get("Authorization") or ""
        with lock:
            try:
                st, r = 200, floor.handle(a, auth[7:])
            except C.No as e:
                st, r = e.status, {"error": e.error, "say": e.say}
        b = json.dumps(r).encode()
        self.send_response(st)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    said = []
    r = O.refresh(db, log=said.append)
    print("open charts from the real sources:", json.dumps(r), said, flush=True)
    if r["charts"] < 20:
        print("filled up with made-up figures:", O.refresh(db, T.fake)["charts"], flush=True)
    ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1]) if len(sys.argv) > 1 else 8899), H).serve_forever()
