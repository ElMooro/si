#!/usr/bin/env python3
"""ops 17903 - the phone app's calendar over its real address, asked with an owner's seat in the test room: the live rows, one
release's record, an error note written and read back. A stranger's seat gets nothing. The test room is emptied afterwards.
Names and counts only: the figures are licensed to the owner and this report is public."""
from pathlib import Path
import json
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "lambdas" / "justhodl-community" / "source")]
FN = "justhodl-community"


def main():
    import boto3
    from ops_report import report
    import cf_core as C
    from cf_store import Dynamo
    fails = []
    with report("ops_17903_phone_calendar_live") as r:
        def check(ok, words):
            (r.ok if ok else r.fail)(words)
            if not ok:
                fails.append(words)
        ssm, lam = (boto3.client(x, region_name="us-east-1") for x in ("ssm", "lambda"))
        conf = json.loads(ssm.get_parameter(Name="/justhodl/community/config", WithDecryption=True)["Parameter"]["Value"])
        url = lam.get_function_url_config(FunctionName=FN)["FunctionUrl"]

        def ask(op, seat, **a):
            t = time.time()
            q = urllib.request.Request(url, data=json.dumps({"op": op, **a}).encode(), headers={"Content-Type": "application/json", "Authorization": "Bearer " + seat, "User-Agent": "JustHodl ops"})
            try:
                with urllib.request.urlopen(q, timeout=40) as x:
                    return x.status, json.loads(x.read()), time.time() - t
            except urllib.error.HTTPError as e:
                return e.code, json.loads(e.read() or b"{}"), time.time() - t
        owner = C.mint(conf["secret"], "ops-owner", "test", days=0.02, n="Ops", o=1)
        other = C.mint(conf["secret"], "ops-other", "test", days=0.02, n="Other")
        db = Dynamo(FN, boto3.client("dynamodb", region_name="us-east-1"))
        try:
            st, j, s = ask("calendar", owner)
            rows = j.get("rows") or []
            check(st == 200 and len(rows) > 150, f"calendar: {st}, {len(rows)} rows in {s:.1f} s, as of {time.strftime('%H:%M:%S', time.gmtime((j.get('at') or 0) / 1000))} UTC {j.get('say', '')}")
            check(all(len(x) == 8 for x in rows) and rows == sorted(rows, key=lambda x: x[0]), "calendar: eight fields each, oldest first")
            st, j2, s = ask("calendar", owner)
            check(st == 200, f"calendar again: {s:.2f} s, the same answer: {j2.get('at') == j.get('at')}")
            for n in ("Initial Jobless Claims", "Non Farm Payrolls", "Inflation Rate YoY"):
                st, j, s = ask("release", owner, name=n)
                p = j.get("past") or []
                check(st == 200 and len(p) > 60, f"record of {n}: {len(p)} times, {p[0][0] if p else '?'} to {p[-1][0] if p else '?'}, {s:.1f} s")
            st, j, s = ask("trace", owner, app="ops", rows=[{"at": "now", "kind": "test", "what": "a note"}])
            check(st == 200 and len(db.query("test/TRACE", limit=5)) >= 1, "an error note is kept")
            got = [ask(op, other)[0] for op in ("calendar", "release", "trace")]
            check(got == [403] * 3, f"nobody but the owner: {got}")
        finally:
            for k in ("test/TRACE", "test/U#ops-owner", "test/U#ops-other"):
                db.clear(k)
            for k, x in (("test/U", "ops-owner"), ("test/U", "ops-other")):
                db.write([("del", k, x)])
            r.log("the test room is empty again")
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
