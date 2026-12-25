"""ops 17259 - read-only: who asked the data proxy for the owner's own sign-in (/owner-session, live since Dec 25 15:13 UTC) with the service secret that is now gone.
From Cloudflare's own log of the Worker, kinds of caller only.  Sealed; public: counts only."""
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


def main():
    from ops_report import report
    import sealed_report
    out = {}
    with report("ops_17259_who_asked_for_a_sign_in") as r:
        r.heading("ops 17259 - who asked for the owner's sign-in")
        now = int(time.time() * 1000)
        for name, needle in (("data proxy", "/owner-session"), ("door", "/_door/session"), ("door link", "/_door/link/open")):
            q = {"queryId": "jh-17259", "timeframe": {"from": now - 3 * 86400000, "to": now}, "view": "events", "limit": 500, "parameters": {"needle": {"value": needle, "matchCase": False}}}
            req = urllib.request.Request("https://api.cloudflare.com/client/v4/accounts/%s/workers/observability/telemetry/query" % os.environ["CLOUDFLARE_ACCOUNT_ID"], data=json.dumps(q).encode(), method="POST",
                                         headers={"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"], "Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(req, timeout=60) as f:
                    ev = (((json.loads(f.read()).get("result") or {}).get("events") or {}).get("events")) or []
                seen = Counter()
                for e in ev:
                    w = e.get("$workers") or {}
                    x = (w.get("event") or {}).get("request") or {}
                    if needle not in str(x.get("path") or x.get("url") or ""):
                        continue
                    cf = x.get("cf") or {}
                    seen[" | ".join([time.strftime("%d %H", time.gmtime((e.get("timestamp") or 0) / 1000)), str(w.get("scriptName")), str(x.get("path"))[:40], str((w.get("event") or {}).get("response", {}).get("status")), str(cf.get("asn")), str(cf.get("region")), str((x.get("headers") or {}).get("user-agent"))[:50]])] += 1
                out[name] = {"events": len(ev), "kinds": sorted(seen.items())}
            except urllib.error.HTTPError as e:
                out[name] = {"refused": e.code, "says": e.read(300).decode(errors="replace")}
        # Everybody who brought one of our own headers, by network and program: was there anyone but our engines, checks and apps?  Only that the header was there.
        for header in ("x-jh-pass", "x-jh-door", "x-jh-service-token"):
            q = {"queryId": "jh-17259-" + header, "timeframe": {"from": now - 7 * 86400000, "to": now}, "view": "calculations", "limit": 200,
                 "parameters": {"calculations": [{"operator": "count"}], "filters": [{"key": "$workers.event.request.headers." + header, "operation": "exists", "type": "string"}],
                                "groupBys": [{"type": "string", "value": k} for k in ("$workers.scriptName", "$workers.event.request.cf.asn", "$workers.event.request.headers.user-agent")]}}
            req = urllib.request.Request("https://api.cloudflare.com/client/v4/accounts/%s/workers/observability/telemetry/query" % os.environ["CLOUDFLARE_ACCOUNT_ID"], data=json.dumps(q).encode(), method="POST",
                                         headers={"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"], "Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(req, timeout=90) as f:
                    res = json.loads(f.read()).get("result") or {}
                rows = [(a.get("value") or a.get("count"), [g.get("value") for g in a.get("groups", [])]) for c in res.get("calculations") or [] for a in c.get("aggregates") or []]
                out[header] = {"rows": [[n, [str(x)[:60] for x in g]] for n, g in rows][:200], "stats": res.get("statistics"), "run": {k: (res.get("run") or {}).get(k) for k in ("status", "timeframe")}}
            except urllib.error.HTTPError as e:
                out[header] = {"refused": e.code, "says": e.read(400).decode(errors="replace")}
        r.log("; ".join("%s: %s" % (k, ("log not open to us (%s)" % v["refused"]) if "refused" in v else "%d events, %d kinds" % (v["events"], len(v["kinds"])) if "events" in v else "%d kinds of caller" % len(v["rows"])) for k, v in out.items()))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
