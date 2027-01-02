#!/usr/bin/env python3
"""ops 17710 - the deployed famous investors engine run once as its schedule will run it, on the rebuilt books.

No new session has closed since the books' day, so nothing is decided: the run rewrites the page document and the same saved books."""
from pathlib import Path
import base64
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-investor-styles" / "source")]
NAME, FN = "ops_17710_investor_styles_day_run", "justhodl-investor-styles"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import lambda_function as E
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    bad = 0
    with report(NAME) as r:
        old = E.get_json(E.DOC)
        a = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=b"{}")
        out = a["Payload"].read().decode()
        r.log(base64.b64decode(a.get("LogResult", "")).decode()[-900:])
        new = E.get_json(E.DOC)
        book = lambda d: {i: [(h["t"], round(h["weight"], 4)) for h in d["styles"][i]["holdings"]] for i in d["order"]}  # noqa: E731
        same = book(old) == book(new)
        for ok, t in ((not a.get("FunctionError"), "finished: %s" % out[:400]), (new.get("version") == E.VERSION, "version %s" % new.get("version")), (same or new["as_of"] != old["as_of"], "same holdings and sizes on the same day: %s (%s, %s)" % (same, old["as_of"], new["as_of"]))):
            (r.ok if ok else r.fail)(t)
            bad += not ok
        r.log(json.dumps({i: len(new["styles"][i]["holdings"]) for i in new["order"]}))
    if bad:
        sys.exit(1)


if __name__ == "__main__":
    main()
