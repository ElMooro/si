"""ops 7157 - the stand-in's two folders are for the engines only: refused to anyone outside the account.

Found by ops 7156 (first light of justhodl-actions-index): a stranger asking the bucket for
data/warm/massive-standin/dividends/KO.json.gz was answered HTTP 200.  data/ is a published folder, whatever a key
ends with.  The rule for new work since 2026-11-28 (ops 7016): a document for the engines only sits in a closed folder.
Two folders made for the stand-in for Massive are read by engines alone (no page, no site script, no worker):

    data/warm/massive-standin/*     a listed ticker's dividends and splits (justhodl-actions-index), and later top-ups
    data/warm/exchange-bars/*       coins and currency crosses (justhodl-exchange-bars)

What this does: adds those two patterns to the ONE statement ops 7016 made (JustHodlEnginesOnly20261128: s3:GetObject
and s3:GetObjectVersion refused to any caller outside this account).  Engines, ops and the owner are inside the account
and are not touched.  Nothing is deleted or moved; no other statement changes.
  before: no page / contract / worker reads either folder; the policy stays inside its size limit; the policy as it
          was is kept under backups/bucket-policy/ (a closed folder)
  after:  the keys are refused from outside at the bucket, the data proxy and the site; read from inside as before;
          what the site publishes is served as before

APPLY is False on the first run: everything is checked and nothing is changed.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7157_close_standin_folders_to_outsiders"
APPLY = False
REGION, LIVE, ACCOUNT = "us-east-1", "justhodl-dashboard-live", "857687956942"
ARN = "arn:aws:s3:::%s/" % LIVE
SID = "JustHodlEnginesOnly20261128"
HAD = ["backups/*", "damodaran/*"]
ADD = ["data/warm/massive-standin/*", "data/warm/exchange-bars/*"]
BASE, PROXY = "https://justhodl.ai", "https://justhodl-data-proxy.raafouis.workers.dev"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
CLOSED = ["data/warm/massive-standin/dividends/KO.json.gz", "data/warm/massive-standin/splits/AAPL.json.gz", "data/warm/massive-standin/_index/actions-manifest.json",
          "data/warm/massive-standin/_index/actions-state.json.gz", "data/warm/exchange-bars/BTCUSD.json.gz", "data/warm/exchange-bars/manifest.json"]
STILL_SERVED = ["data/equity-risk-premium.json", "data/gf-value.json", "data/warm/damodaran/manifest.json", "data/13f-book.json", "data/leaders.json", "liquidity-data.json", "errors/recent.json"]
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def outside(url):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Range": "bytes=0-0", "Cache-Control": "no-cache"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as exc:
        return exc.code
    except Exception as exc:                  # noqa: BLE001
        return "no answer (%s)" % type(exc).__name__


def listed(x):
    return x if isinstance(x, list) else [x]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    fails = []
    with report(NAME) as r:
        def say(text):
            r.log(clean(text)[:1900])

        def ck(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1800])
            if not ok:
                fails.append(text)

        def asked(keys):
            bust = int(time.time())
            return {k: (outside("https://%s.s3.amazonaws.com/%s" % (LIVE, k)), outside("%s/%s?probe=%d" % (PROXY, k, bust)), outside("%s/%s?probe=%d" % (BASE, k, bust))) for k in keys}

        r.heading("7157 - the stand-in's two folders closed to outsiders (%s), %s" % ("APPLY" if APPLY else "dry run", datetime.now(timezone.utc).isoformat(timespec="minutes")))

        r.section("1. The rule")
        pol = json.loads(s3.get_bucket_policy(Bucket=LIVE)["Policy"])
        before_text = json.dumps(pol, separators=(",", ":"))
        have = next((st for st in pol["Statement"] if st.get("Sid") == SID), None)
        had_now = sorted(x[len(ARN):] for x in listed((have or {}).get("Resource") or []))
        ck(have is not None and have.get("Effect") == "Deny" and have.get("Principal") == "*" and have.get("Condition") == {"StringNotEquals": {"aws:PrincipalAccount": ACCOUNT}}
           and sorted(listed(have.get("Action"))) == ["s3:GetObject", "s3:GetObjectVersion"] and set(HAD) <= set(had_now) and set(had_now) <= set(HAD + ADD),
           "the statement %s is there as ops 7016 made it (Deny, anyone, GetObject + GetObjectVersion, unless the caller's account is this one); it closes %s" % (SID, had_now))
        statement = dict(have or {}, Resource=[ARN + p for p in HAD + ADD])
        new = dict(pol, Statement=[statement if st.get("Sid") == SID else st for st in pol["Statement"]])
        new_text = json.dumps(new, separators=(",", ":"))
        say("policy: %d statements, %d bytes now -> %d statements, %d bytes (limit 20,480)%s" % (
            len(pol["Statement"]), len(before_text), len(new["Statement"]), len(new_text), " | both folders are already closed" if set(ADD) <= set(had_now) else ""))
        ck(len(new_text) <= 20480 - 256 and len(new["Statement"]) == len(pol["Statement"]), "the policy stays inside its size limit with room to spare (%d bytes left), and gains no statement" % (20480 - len(new_text)))

        r.section("2. Nobody outside the engines reads them")
        contracts = (ROOT / "config/page-data-contracts.json").read_text(errors="replace")
        readers = ["config/page-data-contracts.json"] if re.search(r"warm/(massive-standin|exchange-bars)/", contracts) else []
        for path in list(ROOT.glob("*.html")) + list(ROOT.glob("*.js")) + list((ROOT / "cloudflare").rglob("*.js")) + list((ROOT / "cloudflare").rglob("*.mjs")):
            try:
                text = path.read_text(errors="replace")
            except Exception:                 # noqa: BLE001
                continue
            if re.search(r"warm/(massive-standin|exchange-bars)/", text):
                readers.append(path.name)
        ck(not readers, "no page, site script, worker or page contract reads either folder (%s)" % (readers[:5] or "none"))
        engines = sorted({p.parts[-3] for p in (ROOT / "aws" / "lambdas").glob("*/source/*.py") if re.search(r"warm/(massive-standin|exchange-bars)/", p.read_text(errors="replace"))})
        say("engines that name them in their own code: %s; and aws/shared/massive_standin.py, bundled into the shim's importers" % engines)
        was = {k: outside("https://%s.s3.amazonaws.com/%s" % (LIVE, k)) for k in CLOSED}     # the bucket only: asking the proxy now would leave it a copy to hand out afterwards
        say("asked from outside before, at the bucket: %s" % json.dumps(was))
        served_before = asked(STILL_SERVED)
        say("what the site publishes, before: %s" % json.dumps(served_before))
        inside_before = {}
        for k in CLOSED:
            try:
                inside_before[k] = s3.head_object(Bucket=LIVE, Key=k)["ContentLength"]
            except Exception as exc:          # noqa: BLE001
                inside_before[k] = type(exc).__name__
        ck(all(isinstance(v, int) for v in inside_before.values()), "read from inside the account before: %s" % inside_before)

        if not APPLY:
            say("dry run: the policy was not changed. Set APPLY = True to make the change.")
            r.kv(applied=False, policy_bytes_after=len(new_text), failed_checks=len(fails))
            if fails:
                r.fail("%d check(s) failed" % len(fails))
                sys.exit(1)
            r.ok("dry run complete: nothing changed")
            return
        if fails:
            r.fail("%d check(s) failed before the change; the policy was not changed" % len(fails))
            sys.exit(1)

        r.section("3. The change")
        if have == statement:
            say("the statement already closes both folders: nothing to change")
        else:
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            keep = "backups/bucket-policy/%s-before-standin-folders.policy" % stamp
            s3.put_object(Bucket=LIVE, Key=keep, Body=gzip.compress(json.dumps(pol, indent=1).encode()), ContentType="application/gzip", CacheControl="no-store")
            say("the policy as it was is kept at %s (%d bytes of text)" % (keep, len(before_text)))
            s3.put_bucket_policy(Bucket=LIVE, Policy=new_text)
        now_pol = json.loads(s3.get_bucket_policy(Bucket=LIVE)["Policy"])
        ck(any(st == statement for st in now_pol["Statement"]) and [st for st in now_pol["Statement"] if st.get("Sid") != SID] == [st for st in pol["Statement"] if st.get("Sid") != SID],
           "the policy carries the statement with four folders and every other statement it had, unchanged")

        r.section("4. From outside and from inside, after")
        time.sleep(20)
        now_ = asked(CLOSED)
        say("asked from outside after (bucket, data proxy, site): %s" % json.dumps(now_))
        ck(all(v[0] == 403 for v in now_.values()), "the bucket refuses every one of them to a stranger")
        ck(all(v[1] in (403, 404) and v[2] in (403, 404) for v in now_.values()), "the data proxy and the site hand none of them out either")
        inside = {}
        for k in CLOSED:
            try:
                inside[k] = len(s3.get_object(Bucket=LIVE, Key=k)["Body"].read())
            except Exception as exc:          # noqa: BLE001
                inside[k] = type(exc).__name__
        ck(inside == inside_before, "read from inside the account as before: %s" % inside)
        served_after = asked(STILL_SERVED)
        ck(served_after == served_before, "what the site publishes is served as before: %s" % json.dumps(served_after))
        r.kv(applied=True, policy_bytes_after=len(new_text), failed_checks=len(fails))
        if fails:
            r.fail("%d check(s) failed AFTER the change - the policy as it was is under backups/bucket-policy/" % len(fails))
            sys.exit(1)
        r.ok("both folders are for the engines only")


if __name__ == "__main__":
    main()
