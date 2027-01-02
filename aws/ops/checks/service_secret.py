"""Changing the service secret (SSM /justhodl/api-admin/token) with nothing going dark (Khalid, 2026-12-25: "Yes, replace the pass").

The door key, the pass and the bucket's word are all made from it (aws/shared/jh_pass.py, src/door-pass.js). The way, each step on its own:

  add      a new secret is made and kept as the second one (/justhodl/api-admin/token-2); the bucket answers the words of both.
           Then deploy-workers for the three Workers: they accept both, and count every use of the second (KV door:second:*).
  swap     first and second change places, every engine that holds the secret starts again with the new one, and the engines that
           keep it in a setting get it there. Then deploy-workers once more. Doing `swap` again is the way back.
  drop     the second is forgotten: parameter gone, the bucket answers one word. Then deploy-workers once more.

Nothing here prints or returns a value. docs/ops/SIGN_IN_DOOR.md has the order and what to look at between the steps."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import json
import os
import re
import secrets
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops/checks"))
import door_bucket  # noqa: E402

FIRST, SECOND, SETTING, REGION = "/justhodl/api-admin/token", "/justhodl/api-admin/token-2", "JH_SERVICE_TOKEN", "us-east-1"
KV = "https://api.cloudflare.com/client/v4/accounts/%s/storage/kv/namespaces/43a046649f05407dac2b9e50a489e2e9"
MARK = " (starting again)"
# Engines that read the parameter themselves and are not found by what they import.
READERS = ("justhodl-ask", "justhodl-brain-check", "justhodl-brain-sync", "justhodl-tv-notes-ingest", "justhodl-trade-journal", "justhodl-watchlist", "justhodl-ai", "justhodl-door-relay")


def clients():
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 12, "mode": "adaptive"}, max_pool_connections=20)
    return {n: boto3.client(n, region_name=REGION, config=cfg) for n in ("ssm", "lambda", "s3")}


def value(ssm, name=FIRST):
    return ssm.get_parameter(Name=name, WithDecryption=True)["Parameter"]["Value"]


def keep(ssm, name, secret):
    """The same kind of key as the first parameter has, so whoever reads the first can read this one's successor."""
    about = [p for p in ssm.describe_parameters(ParameterFilters=[{"Key": "Name", "Values": [FIRST]}])["Parameters"]]
    extra = {"KeyId": about[0]["KeyId"]} if about and about[0].get("KeyId") else {}
    ssm.put_parameter(Name=name, Value=secret, Type="SecureString", Overwrite=True, **extra)
    if value(ssm, name) != secret:
        raise SystemExit("the store did not keep " + name)


def bucket(c, words):
    """Both words while there are two; only when the bucket is closed at all."""
    now = json.loads(c["s3"].get_bucket_policy(Bucket=door_bucket.BUCKET)["Policy"])
    if not any(s.get("Sid") == door_bucket.OPEN_SID for s in now["Statement"]):
        return "open, left as it is"
    door_bucket.put("on", c["s3"], words)
    return "answers %d word%s" % (len(words), "" if len(words) == 1 else "s")


def add(c):
    old = value(c["ssm"])
    if door_bucket.second(c["ssm"]):
        raise SystemExit("a second secret is there already: a change is under way")
    new = secrets.token_urlsafe(48)
    keep(c["ssm"], SECOND, new)
    return bucket(c, [door_bucket.made(old), door_bucket.made(new)])


def named(root=ROOT):
    """Every engine whose own files say that it holds the secret (a minute or two of reading)."""
    sys.path.insert(0, str(root / "scripts"))
    from shared_dependents import dependents
    out = set(dependents(root, ["aws/shared/jh_pass.py", "aws/shared/private_artifact.py", "aws/shared/door_guard.py"])) | set(READERS)
    for p in (root / "aws/lambdas").glob("*/config.json"):
        if '"door_guard.' in p.read_text() or SETTING in p.read_text():
            out.add(p.parent.name)
    for p in (root / "aws/lambdas").glob("*/source/**/*.py"):
        if "api-admin/token" in p.read_text(errors="replace"):
            out.add(p.relative_to(root / "aws/lambdas").parts[0])
    return out


def holders(c, known=None):
    """(every live engine that holds the secret, those of them that keep it in a setting)"""
    live, setting = set(), set()
    for page in c["lambda"].get_paginator("list_functions").paginate():
        for f in page["Functions"]:
            live.add(f["FunctionName"])
            if SETTING in ((f.get("Environment") or {}).get("Variables") or {}):
                setting.add(f["FunctionName"])
    return sorted(((named() if known is None else known) & live) | setting), setting


def ready(lam, name, tries=60):
    for _ in range(tries):
        f = lam.get_function_configuration(FunctionName=name)
        if f.get("LastUpdateStatus", "Successful") != "InProgress" and f.get("State", "Active") != "Pending":
            return f
        time.sleep(1)
    raise RuntimeError("still updating")


def start_again(lam, name, secret=None):
    """Every running copy is let go, so the next one reads the secret afresh. The engine's settings end exactly as they were."""
    for attempt in range(4):
        try:
            f = ready(lam, name)
            if secret is not None and SETTING in ((f.get("Environment") or {}).get("Variables") or {}):
                env = dict(f["Environment"]["Variables"])
                if env[SETTING] == secret:
                    return "had it"
                env[SETTING] = secret
                lam.update_function_configuration(FunctionName=name, Environment={"Variables": env}, RevisionId=f["RevisionId"])
                ready(lam, name)
                return "setting"
            was = f.get("Description", "")
            was = was[:-len(MARK)] if was.endswith(MARK) else was
            lam.update_function_configuration(FunctionName=name, Description=was[:256 - len(MARK)] + MARK, RevisionId=f["RevisionId"])
            for again in range(6):                                           # its own words always come back
                g = ready(lam, name)
                try:
                    lam.update_function_configuration(FunctionName=name, Description=was, RevisionId=g["RevisionId"])
                    break
                except Exception:  # noqa: BLE001
                    if again == 5:
                        raise
                    time.sleep(2)
            ready(lam, name)
            return "again"
        except Exception as e:  # noqa: BLE001  (a deploy at the same moment: once more)
            if attempt == 3:
                return "FAILED " + type(e).__name__
            time.sleep(3 + 3 * attempt)


def follow_aliases(lam, name, secret):
    """An alias (such as `live`) runs a published version, and a version keeps the settings it was published with. So an engine
    started through an alias kept the old secret after the Dec 25 swap and was refused for two days (risk sizer, portfolio
    snapshot; found Dec 27, ops 18417-18419). Each alias whose version keeps the setting with another value moves to a new
    version published from $LATEST, which holds the secret by then. $LATEST is what the deploy lane last put in place."""
    try:
        aliases = lam.list_aliases(FunctionName=name).get("Aliases", [])
    except Exception:  # noqa: BLE001  (no aliases, or a client without them)
        return 0
    moved = 0
    for a in aliases:
        env = (lam.get_function_configuration(FunctionName=name, Qualifier=a["FunctionVersion"]).get("Environment") or {}).get("Variables") or {}
        if SETTING not in env or env[SETTING] == secret:
            continue
        f = ready(lam, name)
        extra = {"CodeSha256": f["CodeSha256"]} if f.get("CodeSha256") else {}
        new = lam.publish_version(FunctionName=name, Description="the service secret in use", **extra)["Version"]
        lam.update_alias(FunctionName=name, Name=a["Name"], FunctionVersion=new)
        moved += 1
    return moved


def swap(c, workers=8):
    """First and second change places. Run it again to go back."""
    first, other = value(c["ssm"]), door_bucket.second(c["ssm"])
    if not other or other == first:
        raise SystemExit("there is no second secret to change to")
    names, setting = holders(c)
    keep(c["ssm"], FIRST, other)
    keep(c["ssm"], SECOND, first)
    with ThreadPoolExecutor(workers) as ex:
        did = dict(zip(names, ex.map(lambda n: start_again(c["lambda"], n, other), names)))
    moved = sum(follow_aliases(c["lambda"], n, other) for n in sorted(setting))
    return {"engines": len(names), "in a setting": sorted(setting), "aliases moved": moved,
            "failed": sorted(n for n, d in did.items() if d.startswith("FAILED")),
            "did": {k: sum(d == k for d in did.values()) for k in sorted(set(did.values()))}}


def drop(c):
    if not door_bucket.second(c["ssm"]):
        raise SystemExit("there is no second secret")
    said = bucket(c, [door_bucket.made(value(c["ssm"]))])
    c["ssm"].delete_parameter(Name=SECOND)
    return said


def earlier(ssm, back=1):
    """The secret before the one in use, from the store's own history: for the proof that it opens nothing, and for the way back."""
    seen, now = [], value(ssm)
    for page in ssm.get_paginator("get_parameter_history").paginate(Name=FIRST, WithDecryption=True):
        seen += [(h["Version"], h["Value"]) for h in page["Parameters"]]
    older = [v for _, v in sorted(seen, reverse=True) if v != now]
    return older[back - 1] if len(older) >= back else ""


def cf(path, method="GET", body=None):
    q = urllib.request.Request(KV % os.environ["CLOUDFLARE_ACCOUNT_ID"] + path, method=method, data=body, headers={"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"]})
    with urllib.request.urlopen(q, timeout=30) as f:
        return f.read()


def kv_keys(prefix):
    out, cursor = [], ""
    while True:
        d = json.loads(cf("/keys?prefix=%s&limit=1000%s" % (urllib.parse.quote(prefix, safe=""), "&cursor=" + cursor if cursor else "")))
        out += [k["name"] for k in d["result"]]
        cursor = (d.get("result_info") or {}).get("cursor") or ""
        if not cursor:
            return out


def kv(name):
    return cf("/values/" + urllib.parse.quote(name, safe="")).decode()


def uses():
    """What the Workers counted: [(when written, Worker, kind of caller, times)], the newest first."""
    names = kv_keys("door:second:")
    with ThreadPoolExecutor(12) as ex:
        docs = list(zip(names, ex.map(lambda n: json.loads(kv(n)), names)))
    return sorted(((d["at"], n.split(":")[2], what, times) for n, d in docs for what, times in d["n"].items()), reverse=True)
