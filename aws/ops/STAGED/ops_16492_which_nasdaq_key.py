"""ops 16492 (retail tracker task): which Nasdaq Data Link key is the right one?

ops 7994/7996 (Dec 15 19:32-19:44 UTC) read Sharadar fine with the 20-character key then in Parameter Store.  At 19:57:54
the parameter was replaced with a 32-character key, and every call with it since 20:10 has answered 429 QELx06 "account
temporarily disabled", while Nasdaq support says (Dec 23) the account is enabled and their own RTAT test works.

This op makes two single plain curl requests from this GitHub-hosted runner, about a minute apart, to
data.nasdaq.com/api/v3/datatables/NDAQ/RTAT.json?qopts.per_page=1 :
  a) with the stored 32-character key (parameter version 2),
  b) with the older 20-character key (parameter version 1),
and records time, HTTP status and Nasdaq's full error text (both keys masked; a returned row is NOT printed, only how many
rows and the column names).  It then compares the 32-character key, without printing it, with every Parameter Store
value, every Secrets Manager secret and every Lambda environment value (names of matches only), and shows who wrote each
parameter version (LastModifiedUser).  Nothing is changed; no history is loaded."""
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import time
import urllib.parse
from datetime import datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PARAM = "/justhodl/nasdaq-datalink/api-key"


def main():
    import boto3
    from ops_report import report
    ssm = boto3.client("ssm", region_name="us-east-1")
    with report("ops_16492_which_nasdaq_key") as r:
        hist = ssm.get_parameter_history(Name=PARAM, WithDecryption=True, MaxResults=50)["Parameters"]
        cur = ssm.get_parameter(Name=PARAM, WithDecryption=True)["Parameter"]["Value"].strip()
        old = ""
        for v in hist:
            val = (v.get("Value") or "").strip()
            r.log("parameter version %s: set %s by %s, length %d%s" % (v.get("Version"), str(v.get("LastModifiedDate"))[:19],
                  v.get("LastModifiedUser"), len(val), " (current)" if val == cur else ""))
            if val and val != cur and len(val) == 20:
                old = val
        keys = [k for k in (cur, old) if k]

        def mask(s):
            s = str(s)
            for k in keys:
                s = s.replace(k, "<KEY>")
            return s

        def curl(label, key):
            url = "https://data.nasdaq.com/api/v3/datatables/NDAQ/RTAT.json?qopts.per_page=1&api_key=" + urllib.parse.quote(key)
            with tempfile.NamedTemporaryFile("w", delete=False) as cfg:
                cfg.write('url = "%s"\n' % url)
                p = cfg.name
            at = datetime.now(timezone.utc).isoformat(timespec="seconds")
            res = subprocess.run(["curl", "-sS", "--max-time", "40", "-K", p, "-w", "\n__HTTP__%{http_code}"], capture_output=True)
            os.unlink(p)
            raw = res.stdout.decode("utf-8", "replace")
            body, _, st = raw.rpartition("\n__HTTP__")
            st = st.strip()
            r.log("%s: request at %s, GET https://data.nasdaq.com/api/v3/datatables/NDAQ/RTAT.json?qopts.per_page=1&api_key=<KEY>" % (label, at))
            r.log("%s: HTTP %s" % (label, st))
            if st == "200":
                try:
                    d = json.loads(body)
                    dt = d.get("datatable") or {}
                    r.log("%s: %d row(s) came back; columns %s (row not printed: licensed data)" % (
                        label, len(dt.get("data") or []), [c.get("name") for c in dt.get("columns") or []]))
                except Exception:  # noqa: BLE001
                    r.log("%s: 200 but body is not JSON (%d bytes)" % (label, len(body)))
            else:
                r.log("%s: full answer: %s" % (label, mask(body.strip())[:1500] or "(empty body)"))
            if res.stderr:
                r.log("%s: curl stderr: %s" % (label, mask(res.stderr.decode("utf-8", "replace")).strip()[:300]))
            return st, at

        r.section("a) stored key (32 characters)")
        sa, ta = curl("a", cur)
        time.sleep(65)
        r.section("b) older key (20 characters)")
        if old:
            sb, tb = curl("b", old)
        else:
            sb, tb = "no older key", ""
            r.log("b: no 20-character older version found")
        r.kv(a_http=sa, a_at=ta, b_http=sb, b_at=tb)

        r.section("c) does the 32-character key equal any other key in the system?")
        found = []
        tok = None
        names = []
        while True:
            kw = {"MaxResults": 50}
            if tok:
                kw["NextToken"] = tok
            pg = ssm.describe_parameters(**kw)
            names += [x["Name"] for x in pg["Parameters"]]
            tok = pg.get("NextToken")
            if not tok:
                break
        for i in range(0, len(names), 10):
            got = ssm.get_parameters(Names=names[i:i + 10], WithDecryption=True)["Parameters"]
            for g in got:
                if g["Name"] != PARAM and cur in str(g.get("Value") or ""):
                    found.append("ssm " + g["Name"])
                if g["Name"] != PARAM and old and old in str(g.get("Value") or ""):
                    found.append("ssm %s (holds the OLDER key)" % g["Name"])
        r.log("Parameter Store: %d parameters compared" % len(names))
        try:
            sm = boto3.client("secretsmanager", region_name="us-east-1")
            n = 0
            for pg in sm.get_paginator("list_secrets").paginate():
                for s in pg["SecretList"]:
                    n += 1
                    try:
                        v = str(sm.get_secret_value(SecretId=s["ARN"]).get("SecretString") or "")
                    except Exception:  # noqa: BLE001
                        continue
                    if cur in v:
                        found.append("secret " + s["Name"])
            r.log("Secrets Manager: %d secrets compared" % n)
        except Exception as ex:  # noqa: BLE001
            r.log("Secrets Manager: %s" % type(ex).__name__)
        lam = boto3.client("lambda", region_name="us-east-1")
        n = 0
        for pg in lam.get_paginator("list_functions").paginate():
            for f in pg["Functions"]:
                n += 1
                for k, v in (((f.get("Environment") or {}).get("Variables")) or {}).items():
                    if cur in str(v):
                        found.append("env %s:%s" % (f["FunctionName"], k))
                    elif old and old in str(v):
                        found.append("env %s:%s (holds the OLDER key)" % (f["FunctionName"], k))
        r.log("Lambda: %d functions compared" % n)
        r.log("matches: %s" % (found or "none: the 32-character key is stored nowhere else"))
        r.kv(matches=len(found))
        r.ok("a %s, b %s" % (sa, sb))


if __name__ == "__main__":
    main()
