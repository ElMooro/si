"""ops 18600 - read-only: did the owner's phone app come back by itself after the change of the service secret?  From Cloudflare's own log of the lock's Worker.  Sealed; public: counts only."""
from collections import Counter
from pathlib import Path
import base64
import gzip
import json
import os
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))


def ask(q):
    req = urllib.request.Request("https://api.cloudflare.com/client/v4/accounts/%s/workers/observability/telemetry/query" % os.environ["CLOUDFLARE_ACCOUNT_ID"], data=json.dumps(q).encode(), method="POST",
                                 headers={"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"], "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=90) as f:
        return json.loads(f.read()).get("result") or {}


def main():
    from ops_report import report
    import sealed_report
    out = {}
    with report("ops_18600_the_phone_moved_over") as r:
        r.heading("ops 18600 - the phone after the change")
        now = int(time.time() * 1000)
        frame = {"from": now - 100 * 60000, "to": now}
        for name, needle in (("new cookie", "/_door/session"), ("android", "Android"), ("phone updates", "/data/desktop/phone/")):
            try:
                ev = ((ask({"queryId": "jh-18600", "timeframe": frame, "view": "events", "limit": 1000, "parameters": {"needle": {"value": needle, "matchCase": False}}}).get("events") or {}).get("events")) or []
                seen = Counter()
                for e in ev:
                    w = e.get("$workers") or {}
                    x = (w.get("event") or {}).get("request") or {}
                    cf = x.get("cf") or {}
                    seen[" | ".join([time.strftime("%H:%M", time.gmtime((e.get("timestamp") or 0) / 1000)), str(w.get("scriptName")), str(x.get("method")), str(x.get("path"))[:60], str((w.get("event") or {}).get("response", {}).get("status")), str(cf.get("asn")), str(cf.get("region")), str((x.get("headers") or {}).get("user-agent"))[:90]])] += 1
                out[name] = {"events": len(ev), "kinds": sorted(seen.items())}
            except urllib.error.HTTPError as e:
                out[name] = {"refused": e.code, "says": e.read(300).decode(errors="replace")}
        r.log("; ".join("%s: %s" % (k, "log not open to us" if "refused" in v else "%d events" % v["events"]) for k, v in out.items()))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
