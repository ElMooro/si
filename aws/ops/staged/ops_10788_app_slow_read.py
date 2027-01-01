"""ops 10788 - read-only: Khalid, 2027-01-01 02:00 UTC, "My system is very slow and isnt loading" (Windows app, a tab stuck on
Loading). Times the site's pages and data as the app asks for them, and reads, as numbers only, what his devices report to
the data proxy: the video lists' state and speed, and the coding practice. Prints no names, titles, ids or note text
(this report is public). Changes nothing.
"""
import json
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402
import jh_pass  # noqa: E402

PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"


def tok():
    import boto3
    return boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]


def timed(url, hdr=None):
    t = time.time()
    try:
        r = urllib.request.Request(url, headers={"User-Agent": "justhodl-ops", **jh_pass.headers(url), **(hdr or {})})
        with urllib.request.urlopen(r, timeout=40) as x:
            b = x.read()
            return x.status, round(time.time() - t, 2), len(b), b
    except urllib.error.HTTPError as e:
        return e.code, round(time.time() - t, 2), 0, b""
    except Exception as e:  # noqa: BLE001
        return str(type(e).__name__), round(time.time() - t, 2), 0, b""


with report("ops_10788_app_slow_read") as r:
    r.heading("Site and data response times")
    for p in ["/", "/chart.html", "/brain.html", "/ai-progress.html", "/x-desk.html", "/crypto-desk.html", "/jh-chart-engine.js", "/data/risk-on-off.json",
              "/data/sp500-direction/turns.json", "/data/desktop/app-index.json", "/data/moves/board.json"]:
        for i in range(2):
            s, sec, n, _ = timed("https://justhodl.ai" + p)
            r.log(f"{p} try {i+1}: {s} {sec}s {n} bytes")
    for p in ["/quotes?symbols=SPY,QQQ,BTC-USD", "/yf-ohlc?symbol=SPY&range=1mo&interval=1d"]:
        s, sec, n, _ = timed(PROXY + p)
        r.log(f"proxy {p.split('?')[0]}: {s} {sec}s {n} bytes")
    T = tok()
    H = {"X-JH-Service-Token": T}
    r.heading("Video lists (numbers only)")
    s, sec, n, b = timed(PROXY + "/owner-api/brain-videos?lists=1", H)
    r.log(f"lists: {s} {sec}s")
    try:
        d = json.loads(b)
        L = d.get("lists") or []
        r.log(json.dumps({"lists": len(L), "on": sum(1 for x in L if x.get("on")), "videos": sum(int(x.get("n") or 0) for x in L if x.get("on")),
                          "done": sum(int(x.get("done") or 0) for x in L if x.get("on")), "failed": sum(int(x.get("failed") or 0) for x in L if x.get("on")),
                          "left": sum(int(x.get("left") or 0) for x in L if x.get("on")), "awake": d.get("awake"), "every_ms": d.get("every"), "pause": d.get("pause"),
                          "seen": (lambda v: max([x for x in (v.values() if isinstance(v, dict) else [v]) if isinstance(x, (int, float))] or [None]))(d.get("seen")), "at": d.get("at"), "now": int(time.time() * 1000)}))
    except Exception as e:  # noqa: BLE001
        r.log("lists unreadable " + str(e)[:80])
    r.heading("Coding practice (numbers only)")
    s, sec, n, b = timed(PROXY + "/owner-api/ai-practice", H)
    r.log(f"practice: {s} {sec}s")
    try:
        d = json.loads(b)
        comps = d.get("computers") or {}
        rows = comps.values() if isinstance(comps, dict) else comps
        out = []
        for c in rows:
            if not isinstance(c, dict):
                continue
            out.append({k: c.get(k) for k in ("kind", "state", "status", "mode", "seen", "at", "last", "busy", "paused", "why", "v", "version", "freeMb", "memMb", "cpu", "tokens_s", "speed") if k in c})
        r.log(json.dumps({"keys": sorted(d.keys())[:20], "computers": out[:6]})[:3000])
    except Exception as e:  # noqa: BLE001
        r.log("practice unreadable " + str(e)[:80])
