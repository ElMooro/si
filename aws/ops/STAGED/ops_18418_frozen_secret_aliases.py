"""ops 18418 - failing-engines task, Dec 27. Cause found by ops 18417: engines started through an alias (e.g. `live`) run a
published version whose settings were frozen before the Dec 25 service-secret change; the change gave only $LATEST the new
secret, so those versions send the old one and the data proxy refuses them (risk sizer HTTP 401, portfolio snapshot).

For every alias in the account whose version keeps JH_SERVICE_TOKEN in a setting that is not the current secret:
  - if $LATEST has the same code, handler, runtime, memory, timeout, layers and setting names, and holds the current secret,
    a new version is published from $LATEST and the alias moves to it (nothing changes but the secret);
  - otherwise it is only listed.
UNDO per alias: update_alias(FunctionName, Name, FunctionVersion=<old>) (old version printed). No value is printed."""
from pathlib import Path
import hashlib
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
H = lambda v: hashlib.sha256((v or "").encode()).hexdigest()  # noqa: E731
SETTING = "JH_SERVICE_TOKEN"


def shape(c):
    env = (c.get("Environment") or {}).get("Variables") or {}
    return (c.get("CodeSha256"), c.get("Handler"), c.get("Runtime"), c.get("MemorySize"), c.get("Timeout"),
            tuple(sorted(l["Arn"] for l in c.get("Layers") or [])), tuple(sorted(env)),
            tuple(sorted((k, v) for k, v in env.items() if k != SETTING)))


def ready(lam, fn):
    for _ in range(60):
        c = lam.get_function_configuration(FunctionName=fn)
        if c.get("LastUpdateStatus", "Successful") != "InProgress" and c.get("State", "Active") != "Pending":
            return c
        time.sleep(1)
    raise RuntimeError("still updating")


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    cur = H(boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"])
    with report("ops_18418_frozen_secret_aliases") as r:
        r.heading("ops 18418 - frozen versions with the old service secret")
        fixed = listed = checked = 0
        names = [f["FunctionName"] for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"]]
        for fn in sorted(names):
            aliases = [a for p in lam.get_paginator("list_aliases").paginate(FunctionName=fn) for a in p["Aliases"]]
            for a in aliases:
                checked += 1
                v = lam.get_function_configuration(FunctionName=fn, Qualifier=a["FunctionVersion"])
                env = (v.get("Environment") or {}).get("Variables") or {}
                if SETTING not in env or H(env[SETTING]) == cur:
                    continue
                latest = ready(lam, fn)
                lenv = (latest.get("Environment") or {}).get("Variables") or {}
                same = shape(v) == shape(latest) and H(lenv.get(SETTING)) == cur
                if not same:
                    listed += 1
                    diff = [n for n, x, y in zip(("code", "handler", "runtime", "memory", "timeout", "layers", "setting names", "other settings"), shape(v), shape(latest)) if x != y]
                    r.warn("%s:%s (version %s) holds the old secret; $LATEST differs in %s%s - left as is" % (
                        fn, a["Name"], a["FunctionVersion"], ", ".join(diff) or "nothing", "" if H(lenv.get(SETTING)) == cur else " and lacks the current secret"))
                    continue
                new = lam.publish_version(FunctionName=fn, CodeSha256=latest["CodeSha256"],
                                          Description=("ops 18418: same code as v%s, current service secret" % a["FunctionVersion"])[:256])["Version"]
                lam.update_alias(FunctionName=fn, Name=a["Name"], FunctionVersion=new)
                fixed += 1
                r.ok("%s:%s moved from version %s to %s (same code, current secret). UNDO: update_alias FunctionVersion=%s" % (
                    fn, a["Name"], a["FunctionVersion"], new, a["FunctionVersion"]))
        r.kv(aliases_checked=checked, moved=fixed, left_listed=listed)


if __name__ == "__main__":
    main()
