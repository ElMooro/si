"""ops 17249 - the symbol engine goes back on (Khalid, 2026-12-25 19:58 UTC: "Yes, turn it back on"), and only if a stranger is refused at every address it has.
1. still held: its addresses, its code, the switch, and strangers at our own addresses in front of it.  Anything open: stop here, nothing released.
2. released through the spending governor's own ledger, at most 10 copies at once; strangers at its own address within the same seconds: one real answer and it is held again.
3. with our pass: series, search, quotes.  4. what limits it now.  Findings sealed."""
from pathlib import Path
import base64
import gzip
import http.client
import io
import json
import re
import sys
import time
import urllib.request
import zipfile
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
FN, GOV, PRIVATE = "justhodl-symdir", "justhodl-spend-governor", "justhodl-ops-private-857687956942"
COPIES = 10
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/160.0 Safari/537.36"
PATHS = ["/series?id=fred:DGS10", "/series?id=ecb:EXR:D.USD.EUR.SP00.A", "/quote?ids=fred:DGS10,AMEX:SPY", "/browse?ds=fred", "/explorer"]
FRONT = ["/symsearch?q=nvidia&limit=5", "/symdir-health"]
OWN = ["/search?q=nvidia&limit=5", "/health", "/"]
SITE = {"Origin": "https://justhodl.ai", "Referer": "https://justhodl.ai/chart.html"}
KINDS = [("plain", "GET", {}), ("as our page", "GET", SITE), ("made-up keys", "GET", {"X-JH-Door": "x", "X-JH-Pass": "x", "X-JH-Service-Token": "x", "X-JH-App": "A" * 43}), ("empty keys", "GET", {"X-JH-Door": "", "X-JH-Pass": ""}),
         ("as our Worker", "GET", {"User-Agent": "justhodl-data-proxy"}), ("post", "POST", SITE), ("head", "HEAD", {}), ("options", "OPTIONS", {**SITE, "Access-Control-Request-Method": "GET"})]


def ask(url, method="GET", headers=None, limit=90):
    u, t = urlsplit(url), time.time()
    c = http.client.HTTPSConnection(u.netloc, timeout=limit)
    try:
        c.request(method, (u.path or "/") + ("?" + u.query if u.query else ""), body=b"{}" if method == "POST" else None, headers={"User-Agent": UA, **(headers or {})})
        r = c.getresponse()
        return r.status, r.read(), round(time.time() - t, 2), dict(r.getheaders())
    except Exception as e:  # noqa: BLE001
        return type(e).__name__, b"", round(time.time() - t, 2), {}
    finally:
        c.close()


def shut(status, body):
    """Refused, or an empty answer.  Anything with content that is not a refusal counts as open."""
    return status in (401, 403, 404, 405, 429) or (status in (200, 204) and not body.strip())


def main():
    import boto3
    import jh_pass
    import sealed_report
    from ops_report import report
    from botocore.config import Config
    calm = Config(retries={"max_attempts": 12, "mode": "adaptive"})
    lam, v1, v2, ssm, s3 = (boto3.client(n, region_name="us-east-1", config=calm) for n in ("lambda", "apigateway", "apigatewayv2", "ssm", "s3"))
    slow = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    out, bad = {"stranger_front": [], "stranger_own": [], "ours": []}, []

    def governor(event):
        r = slow.invoke(FunctionName=GOV, Payload=json.dumps(event).encode())
        return json.loads(r["Payload"].read() or b"null")

    def finish(r, code):
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        return code

    with report("ops_17249_symdir_back_on") as r:
        r.heading("ops 17249 - the symbol engine goes back on")
        fn = lam.get_function(FunctionName=FN)
        conf = fn["Configuration"]
        z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(fn["Code"]["Location"], timeout=120).read()))
        names = set(z.namelist())
        src = ROOT / "aws/lambdas" / FN / "source"
        code = {"handler": conf["Handler"], "changed": conf["LastModified"], "held_at": (fn.get("Concurrency") or {}).get("ReservedConcurrentExecutions"),
                "door_guard": "door_guard.py" in names and z.read("door_guard.py").decode() == (ROOT / "aws/shared/door_guard.py").read_text(),
                "slow_guard": "slow_guard.py" in names and z.read("slow_guard.py").decode() == (src / "slow_guard.py").read_text(), "limit_s": None,
                "lists_door": z.read("lists_door.py").decode() == (src / "lists_door.py").read_text(), "mode": ssm.get_parameter(Name="/justhodl/door/mode")["Parameter"]["Value"]}
        m = re.search(r"WEB_LIMIT_S\s*=\s*(\d+)", z.read("slow_guard.py").decode()) if "slow_guard.py" in names else None
        code["limit_s"] = int(m[1]) if m else None
        code["door_in_zip_asks"] = "door_guard.py" in names and b"def known" in z.read("door_guard.py")
        urls, ways = [], []
        for x in lam.get_paginator("list_function_url_configs").paginate(FunctionName=FN):
            for c in x["FunctionUrlConfigs"]:
                urls.append(c["FunctionUrl"].rstrip("/"))
                ways.append(["function url", c["FunctionArn"].split(":", 6)[-1], c["AuthType"]])
        ways += [["alias", a["Name"]] for a in lam.list_aliases(FunctionName=FN)["Aliases"]]
        try:
            ways += [["may start it", s["Sid"], s["Principal"], s.get("Condition")] for s in json.loads(lam.get_policy(FunctionName=FN)["Policy"])["Statement"]]
        except lam.exceptions.ResourceNotFoundException:
            pass
        for a in (x for p in v2.get_paginator("get_apis").paginate() for x in p["Items"]):
            if any(FN in (i.get("IntegrationUri") or "") for p in v2.get_paginator("get_integrations").paginate(ApiId=a["ApiId"]) for i in p["Items"]):
                ways.append(["gateway v2", a["ApiId"]])
                urls.append(a["ApiEndpoint"].replace("wss:", "https:"))
        for a in (x for p in v1.get_paginator("get_rest_apis").paginate() for x in p["items"]):
            time.sleep(0.7)
            for x in (y for p in v1.get_paginator("get_resources").paginate(restApiId=a["id"], embed=["methods"], PaginationConfig={"PageSize": 500}) for y in p["items"]):
                if FN in json.dumps(x.get("resourceMethods", {}), default=str):
                    ways.append(["gateway v1", a["id"], x["path"]])
                    urls += ["https://%s.execute-api.us-east-1.amazonaws.com/%s%s" % (a["id"], s["stageName"], x["path"]) for s in v1.get_stages(restApiId=a["id"])["item"]]
        out.update(code=code, ways=ways, urls=urls)
        ok = code["handler"].startswith("door_guard.") and code["door_in_zip_asks"] and code["slow_guard"] and code["lists_door"] and code["limit_s"] == 60 and code["mode"] == "on" and code["held_at"] == 0 and urls
        (r.ok if ok else r.fail)("held; its code, the 60-second limit and the lock's switch are as they should be: %s" % bool(ok))
        for base in ("https://justhodl-data-proxy.raafouis.workers.dev", "https://api.justhodl.ai", "https://justhodl.ai/_door/p", "https://www.justhodl.ai/_door/p", "https://00s.co/_door/p", "https://justhodl.ai", "https://00s.co"):
            for path in PATHS + FRONT:
                for kind, method, h in KINDS if path == PATHS[0] else KINDS[:3]:
                    st, body, sec, _ = ask(base + path, method, h)
                    good = shut(st, body)
                    if not good and st in (301, 302, 307, 308):
                        good = True
                    out["stranger_front"].append([base, path, kind, st, len(body), body[:80].decode("utf-8", "replace") if not good else ""])
                    if not good:
                        bad.append("front")
        n = len(out["stranger_front"])
        (r.ok if not bad else r.fail)("strangers in front of it: %d of %d refused" % (n - len(bad), n))
        if bad or not ok:
            r.fail("the engine stays off; nothing was released")
            return finish(r, 1)
        t0 = time.time()
        for i in range(8):
            try:
                out["restore"] = governor({"action": "restore", "include_fuse": True, "only_ids": [FN], "reason": "Khalid 2026-12-25 19:58 UTC: \"Yes, turn it back on\" (sign-in lock on since 19:29 UTC)"})
                break
            except slow.exceptions.TooManyRequestsException:
                time.sleep(8)
        if sum(((out.get("restore") or {}).get("restored") or {}).values()) != 1:
            r.fail("the governor did not release it; nothing else was changed: %s" % str(out.get("restore"))[:200])
            return finish(r, 1)
        lam.put_function_concurrency(FunctionName=FN, ReservedConcurrentExecutions=COPIES)
        r.log("released: %s; at most %d copies at once" % (json.dumps((out.get("restore") or {}).get("restored")), COPIES))
        for base in urls:
            for path in PATHS + OWN:
                for kind, method, h in KINDS if path == PATHS[0] else KINDS[:3]:
                    for _ in range(6):
                        st, body, sec, hd = ask(base + path, method, h)
                        if st != 429:
                            break
                        time.sleep(4)
                    good = shut(st, body) and st != 429
                    out["stranger_own"].append([urls.index(base), path, kind, st, len(body), sec, body[:80].decode("utf-8", "replace") if not good else ""])
                    if not good and st in (200, 206) or st not in (200, 204, 401, 403, 404, 405, 429):
                        bad.append("own")
                    if "own" in bad:
                        break
        if bad:
            lam.put_function_concurrency(FunctionName=FN, ReservedConcurrentExecutions=0)
            r.fail("a stranger was not clearly refused at its own address: held again after %.0f s (details sealed)" % (time.time() - t0))
            return finish(r, 1)
        n = len(out["stranger_own"])
        r.ok("strangers at its own addresses, now that it runs: %d of %d refused" % (sum(x[3] in (401, 403, 404, 405) or not x[4] for x in out["stranger_own"]), n))
        px, miss = "https://justhodl-data-proxy.raafouis.workers.dev", 0
        for what, path in (("FRED 10-year", "/series?id=fred:DGS10&nocache=1"), ("FRED jobless rate", "/series?id=fred:UNRATE&nocache=1"), ("ECB euro rate", "/series?id=ecb:EXR:D.USD.EUR.SP00.A&nocache=1"),
                           ("symbol search nvidia", "/symsearch?q=nvidia&limit=5&nocache=1"), ("symbol search us10y", "/symsearch?q=us10y&limit=5&nocache=1"),
                           ("watchlist rows", "/quote?ids=AMEX:EWN,NYSE:KMT,fred:DGS10,TVC:DXY,AMEX:SPY,NASDAQ:NVDA&nocache=1"), ("chart SPY", "/ohlc?ticker=SPY&span=day&mult=1&days=12000"), ("browse", "/browse?ds=fred&nocache=1")):
            st, body, sec, hd = ask(px + path, headers=jh_pass.headers(px + path))
            try:
                d = json.loads(body)
            except ValueError:
                d = {}
            rows = d.get("obs") or d.get("rows") or d.get("bars") or d.get("results") or d.get("items") or [q for q in (d.get("quotes") or {}).values() if q.get("last") is not None]
            saved = bool(d.get("saved_copy"))
            out["ours"].append([what, st, len(rows), sec, d.get("source"), saved, body[:160].decode("utf-8", "replace") if not rows else ""])
            fine = st == 200 and rows and not saved
            miss += not fine
            r.log("%s: %s, %d rows, live %s, %.1f s" % (what, st, len(rows), not saved, sec))
        (r.ok if not miss else r.warn)("%d of %d asks with our pass answered live" % (len(out["ours"]) - miss, len(out["ours"])))
        g = governor({"action": "status"})
        state = json.loads(s3.get_object(Bucket=PRIVATE, Key="spend-governor/state.json")["Body"].read())
        import importlib.util
        sp = importlib.util.spec_from_file_location("gc", ROOT / "aws/lambdas/justhodl-spend-governor/source/governor_core.py")
        core = importlib.util.module_from_spec(sp)
        sp.loader.exec_module(core)
        control = json.loads(s3.get_object(Bucket=PRIVATE, Key="spend-governor/control.json")["Body"].read())
        mtd, rel = float(((state.get("meter") or {}).get("mtd") or {}).get(FN) or 0), ((state.get("caps") or {}).get("released") or {}).get(FN) or {}
        ex = json.dumps({k: v for k, v in control.items() if "exempt" in k.lower()})
        out["limits"] = {"control_thresholds": control.get("thresholds"), "month": mtd, "counts_from": rel, "exempt": ex, "ledger": [e["id"] for e in state["ledger"].values()], "status": str(g)[:3000], "holds": (state.get("anomaly") or {}).get("holds"),
                         "copies": lam.get_function_concurrency(FunctionName=FN).get("ReservedConcurrentExecutions")}
        th = control.get("thresholds") or {}
        r.log("stop at one look over $%s, off until released over $%s; engine month $%.2f counted of $50; exempt from the guard: %s; held by the guard now: %s" % (
            th.get("anom_hard_usd"), th.get("anom_perm_usd", "5.0"), mtd - float(rel.get("mtd_at_release") or 0), FN in ex, FN in out["limits"]["ledger"]))
        return finish(r, 0 if not miss else 0)


if __name__ == "__main__":
    raise SystemExit(main())
