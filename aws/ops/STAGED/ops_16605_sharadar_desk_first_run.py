"""ops 16605 (Sharadar page, Khalid Dec 24 01:57 UTC): create the private Sharadar desk engine and count what the bank holds.

The engine answers only the data service's owner route by service token. This op proves a stranger is refused, then asks it
directly (as the account, no web) and prints counts and column names, never a figure, a company or a person."""
import json
import pathlib
import sys
import time
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
FN = "justhodl-sharadar-desk"


def main():
    import boto3
    from botocore.config import Config
    from botocore.exceptions import ClientError
    from ops_report import report
    import _lambda_deploy_helpers as H
    import sharadar_bank as B
    import sharadar_cover as C
    bad = []
    with report("ops_16605_sharadar_desk_first_run") as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:900])
            if not ok:
                bad.append(str(text)[:200])

        cfg = json.loads((ROOT / "aws/lambdas" / FN / "config.json").read_text())
        H.deploy_lambda(report=r, function_name=FN, source_dir=ROOT / "aws/lambdas" / FN / "source", env_vars=cfg["env"], timeout=cfg["timeout"],
                        memory=cfg["memory"], description=cfg["description"], create_function_url=True, smoke=False)
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=150, retries={"max_attempts": 0}))
        try:                                                     # new addresses need this second permission too
            lam.add_permission(FunctionName=FN, StatementId="FunctionUrlAllowPublicInvoke", Action="lambda:InvokeFunction", Principal="*", InvokedViaFunctionUrl=True)
        except (ClientError, TypeError, Exception) as e:  # noqa: BLE001
            r.log("second permission: %s" % str(e)[:160])
        url = lam.get_function_url_config(FunctionName=FN)["FunctionUrl"].rstrip("/")
        r.kv(address=url)
        time.sleep(4)
        for head in ({}, {"X-JH-Service-Token": "not-it"}):
            try:
                with urllib.request.urlopen(urllib.request.Request(url + "/board", headers=dict(head, **{"User-Agent": "justhodl-ops"})), timeout=60) as h:
                    code, n = h.status, len(h.read())
            except urllib.error.HTTPError as e:
                code, n = e.code, len(e.read())
            check(code in (401, 403) and n < 300, "a stranger is refused (%s, %d bytes)" % (code, n))

        import private_artifact as PA
        tok = {"x-jh-service-token": PA.service_headers()["X-JH-Service-Token"]}      # never printed

        def ask(path, q=None):
            t0 = time.time()
            x = json.loads(lam.invoke(FunctionName=FN, Payload=json.dumps({"rawPath": path, "queryStringParameters": q or {}, "headers": tok}).encode())["Payload"].read())
            import base64
            import gzip
            raw = x.get("body") or "{}"
            size = len(raw)
            d = json.loads(gzip.decompress(base64.b64decode(raw)) if x.get("isBase64Encoded") else raw)
            return x.get("statusCode"), d, size, round(time.time() - t0, 1)

        code, d, size, s = ask("/board")
        rows = d.get("rows") or []
        full = {c: sum(1 for x in rows if x[i] is not None) for i, c in enumerate(d.get("columns") or [])}
        check(code == 200 and rows and rows[0][0] == "SPY" and d.get("members", 0) >= 495, "board %s: %s rows, %s members, %s others, %s funds, %d bytes, %ss" % (code, len(rows), d.get("members"), d.get("others"), d.get("funds"), size, s))
        r.log("board columns filled: %s %s" % (json.dumps(full), d.get("error") or ""))
        for t in ("AAPL", "SPY", "TWTR"):
            for part in ("info", "prices", "value", "fin", "insiders", "funds", "holders", "news"):
                code, d, size, s = ask("/ticker", {"t": t, "part": part})
                n = d.get("rows") if "rows" in d else d.get("dims")
                extra = {"first": (d["rows"][0][0] if part in ("prices", "value", "funds") and d.get("rows") else None), "cols": len(d.get("columns") or []), "months": len(d.get("months") or []) if part == "insiders" else None,
                         "dims": {k: len(v) for k, v in (d.get("dims") or {}).items()} or None, "holders": d.get("n") if part == "holders" else None}
                r.log("%s %s: %s rows %s, %d bytes, %ss %s %s" % (t, part, code, len(n) if n is not None else "-", size, s, json.dumps({k: v for k, v in extra.items() if v}), d.get("error") or ""))
                if code != 200:
                    bad.append("%s %s %s" % (t, part, code))
        for tb in ("SEP", "SFP", "DAILY", "METRICS", "SF1", "SF2", "SF3A", "SF3B", "ACTIONS", "EVENTS", "SP500", "TICKERS", "INDICATORS"):
            code, d, size, s = ask("/rows", {"table": tb, "limit": "200"})
            r.log("rows %s: %s, %s of %s, %d columns, %d explained, %d bytes, %ss, first row's name in the index fund or members: %s %s" % (tb, code, len(d.get("rows") or []), d.get("of"), len(d.get("columns") or []), len(d.get("guide") or {}), size, s,
                  (d["rows"][0][d["columns"].index("ticker")] == "SPY" or None) if d.get("rows") and "ticker" in d["columns"] else None, d.get("error") or ""))
            if code != 200 or not d.get("rows"):
                bad.append("rows %s %s" % (tb, code))
        code, d, size, s = ask("/rows", {"table": "SF3", "t": "AAPL", "limit": "200"})
        r.log("rows SF3 for one company: %s, %s of %s, asked %s, columns %s" % (code, len(d.get("rows") or []), d.get("of"), json.dumps(d.get("asked")), d.get("columns")))
        code, d, _, _ = ask("/find", {"q": "apple"})
        check(code == 200 and d.get("rows"), "search answers %d names" % len(d.get("rows") or []))
        g = B.get_json(B.s3c(), "sharadar-bank/desk/guide.json.gz", {}) or {}
        r.log("column guide: %s; event codes %d; units words: %s" % (json.dumps({k: len(v) for k, v in (g.get("tables") or {}).items()}), len(g.get("codes") or {}), json.dumps({k: v for k, v in (g.get("tables") or {}).get("SF3", {}).items()})[:900]))
        s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=64, retries={"max_attempts": 8}))
        t0 = time.time()
        C.heavy(s3, log=r.log)
        doc = C.light(s3, B.state(s3))
        r.kv(coverage_seconds=round(time.time() - t0), months=len(doc["names"]), last_day=doc["last_day"])
        for x in doc["tables"]:
            r.log("COVER %-10s first %s last %s rows %s late %s gaps %d %s years %d" % (x["code"], x.get("first"), x.get("last"), x.get("rows"), x.get("late"), len(x["gaps"]), x["gaps"][:12], len(x.get("years") or {})))
        r.kv(problems=len(bad), what=bad[:10])
        if bad:
            sys.exit(1)


if __name__ == "__main__":
    main()
