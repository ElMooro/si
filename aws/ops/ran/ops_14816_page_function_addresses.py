#!/usr/bin/env python3
"""ops 14816 - read only: every engine address (function URL) a page calls straight from the browser: is the engine held, the
address gone or its public permission missing. Only the three that failed in the page check (ops 14811) are opened, as their
pages do; the rest are not called, since a call starts the engine."""
from pathlib import Path
import json
import re
import sys
import urllib.error
import urllib.request

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

CALL = {"a2orhvvfva3kh5r6jx5soijcbm0uecuw", "tgo66l3w3s2trxoizqowfwvo240wclyw", "g65enkjk3uu4woaoy764ow3q340sppvg"}
PAT = re.compile(r"https://([a-z0-9]{20,40})\.lambda-url\.us-east-1\.on\.aws")


def used():
    out = {}
    for f in list(ROOT.glob("*.html")) + list(ROOT.glob("*.js")) + list(ROOT.glob("*/index.html")):
        if "khalid" in f.name:
            continue
        for m in PAT.finditer(f.read_text(errors="ignore")):
            out.setdefault(m.group(1), set()).add(str(f.relative_to(ROOT)))
    return out


def main():
    with report("ops_14816_page_function_addresses") as r:
        lam = boto3.client("lambda", region_name="us-east-1")
        want, owner = used(), {}
        names = [f["FunctionName"] for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"]]
        from concurrent.futures import ThreadPoolExecutor

        def look(n):
            try:
                for u in lam.list_function_url_configs(FunctionName=n)["FunctionUrlConfigs"]:
                    k = PAT.match(u["FunctionUrl"])
                    if k and k.group(1) in want:
                        owner[k.group(1)] = (n, u["AuthType"], (u.get("Cors") or {}).get("AllowOrigins"))
            except Exception as e:
                r.log("%s: %s" % (n, str(e)[:80]))
        with ThreadPoolExecutor(6) as ex:
            list(ex.map(look, names))
        for k, pages in sorted(want.items(), key=lambda x: sorted(x[1])):
            o = owner.get(k)
            try:
                if k not in CALL:
                    raise RuntimeError("not called")
                q = urllib.request.Request("https://%s.lambda-url.us-east-1.on.aws/" % k, headers={"Origin": "https://justhodl.ai", "User-Agent": "jh-ops"})
                a = urllib.request.urlopen(q, timeout=60)
                got = "%s allow-origin %s" % (a.status, a.headers.get("Access-Control-Allow-Origin"))
            except urllib.error.HTTPError as e:
                got = "HTTP %s allow-origin %s %s" % (e.code, e.headers.get("Access-Control-Allow-Origin"), e.read()[:90].decode("utf-8", "replace"))
            except Exception as e:
                got = str(e)[:80]
            held, pol = None, None
            if o:
                held = lam.get_function_concurrency(FunctionName=o[0]).get("ReservedConcurrentExecutions")
                try:
                    pol = [(s.get("Action"), s.get("Principal") if isinstance(s.get("Principal"), str) else "service") for s in json.loads(lam.get_policy(FunctionName=o[0])["Policy"])["Statement"]]
                except Exception as e:
                    pol = str(e)[:60]
            r.log("%s | %s | reserved %s | %s | %s | %s" % (o[0] if o else "no engine has this address", got, held, o[1:] if o else "", pol, ", ".join(sorted(pages))[:120]))


if __name__ == "__main__":
    main()
