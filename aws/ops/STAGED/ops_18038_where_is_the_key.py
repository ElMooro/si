#!/usr/bin/env python3
"""ops 18038 - look only: the owner says the Labor Department key is saved, but /justhodl/dol/api-key is not there.  Which saved
names changed in the last hours, in any region, and in Secrets Manager?  A name that does not look like one of our paths is only
described, never printed (a key may have been pasted into the name).  No value is read."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
import boto3
from botocore.config import Config

SINCE = datetime(2026, 12, 25, 16, 0, tzinfo=timezone.utc)
CFG = Config(connect_timeout=8, read_timeout=20, retries={"max_attempts": 2})


def shown(n):
    plain = n.strip()
    if re.fullmatch(r"/?[a-z0-9_-]{1,24}(/[a-z0-9_-]{1,24}){1,4}/?", plain, re.I) and not re.search(r"[A-Za-z0-9_-]{25,}", plain):
        return repr(n)
    words = [w for w in ("justhodl", "dol", "labor", "api-key", "api", "key") if w in n.lower()]
    return "a name of %d characters, not a path of ours, holding %s, slashes %d, spaces %d" % (len(n), words or "none of our words", n.count("/"), n.count(" "))


def main():
    from ops_report import report
    with report("ops_18038_where_is_the_key") as r:
        regions = boto3.session.Session().get_available_regions("ssm")
        who = boto3.client("sts").get_caller_identity()["Account"]
        r.log("account ends %s, %d regions" % (who[-4:], len(regions)))

        def one(g):
            out = []
            try:
                for pg in boto3.client("ssm", region_name=g, config=CFG).get_paginator("describe_parameters").paginate():
                    for p in pg["Parameters"]:
                        if p["LastModifiedDate"] >= SINCE or "dol" in re.split(r"[/_.-]", p["Name"].lower()):
                            out.append("%s Parameter Store %s %s v%s %s" % (g, shown(p["Name"]), p["Type"], p.get("Version"), p["LastModifiedDate"].astimezone(timezone.utc).strftime("%m-%d %H:%M")))
            except Exception as e:  # noqa: BLE001
                out.append("%s Parameter Store: %s" % (g, getattr(e, "response", {}).get("Error", {}).get("Code") or type(e).__name__))
            try:
                for pg in boto3.client("secretsmanager", region_name=g, config=CFG).get_paginator("list_secrets").paginate():
                    for p in pg["SecretList"]:
                        if p.get("CreatedDate", SINCE) > SINCE or p.get("LastChangedDate", SINCE) > SINCE:
                            out.append("%s Secrets Manager %s %s" % (g, shown(p["Name"]), str(p.get("LastChangedDate") or p.get("CreatedDate"))[:16]))
            except Exception as e:  # noqa: BLE001
                if g in ("us-east-1", "us-east-2", "us-west-2"):
                    out.append("%s Secrets Manager: %s" % (g, getattr(e, "response", {}).get("Error", {}).get("Code") or type(e).__name__))
            return out
        with ThreadPoolExecutor(12) as ex:
            for g, o in zip(regions, ex.map(one, regions)):
                for x in o:
                    r.lines.append("- " + x)


if __name__ == "__main__":
    main()
