#!/usr/bin/env python3
"""ops 7402 - made-up numbers fix (item 3 of the 2026-12-11 audit): run the repaired Google Trends engine once, then a
DRY RUN of switching off the three engines that make up values.

Khalid, 2026-12-11 03:34 UTC: "Fix the next three" (audit item 3: google-trends-agent random data on the sentiment page).

A. justhodl-google-trends v2.0.0 (deployed by commit 5d1033b2) is invoked once and data/google-trends.json read back:
   version, trending items, which indices loaded, their values. (This writes the engine's own document - its normal job.)
B. The switch-off, same method as earlier API-only retirements (ops 6711/6712 era): the spend governor's operator hold
   ({"action":"hold"}) pins reserved concurrency at 0 under stage CAP - manual release only, nothing deleted, way back
   {"action":"release_cap","function":F,"confirm":F,"reason":...}. Engines: google-trends-agent (random interest per
   term, Function URL only, no schedule), ecb-data-daily-updater (fills missing ECB values with random.uniform; no
   trigger since 2026-10-20), ofrapi (random-walk OFR stress series; reserved 0 already). Before anything is held, each
   function's settings and deployment package are backed up to the private bucket.
   run(dry_run=True) reads and reports only; ops 7403 calls run(dry_run=False).
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
REGION, ACCOUNT = "us-east-1", "857687956942"
PRIVATE, LIVE = "justhodl-ops-private-%s" % ACCOUNT, "justhodl-dashboard-live"
GOV = "justhodl-spend-governor"
BACKUP = "backups/retire-made-up-numbers-2026-12-11"
REASON = ("Khalid's rule: real data only - this engine makes up values with random numbers (audit 2026-12-11 item 3, "
          "ops 7402/7403). Restorable: release_cap.")
ENGINES = {
    "google-trends-agent": "every search-interest value is random.randint/uniform; replaced by justhodl-google-trends",
    "ecb-data-daily-updater": "fills missing ECB indicator values with random.uniform into openbb-lambda-data/ecb_data.json",
    "ofrapi": "OFR stress series are a random walk (random.gauss) written to macro-data-lake/scraped_data/ofr/latest.json",
}
AGENT_URL = "https://ohmu2l54tpbgm6jk7e5s6q3jpe0cqvij.lambda-url.us-east-1.on.aws/"


def run_trends(lam, s3, r):
    r.section("A. justhodl-google-trends, one run")
    t0 = time.time()
    resp = lam.invoke(FunctionName="justhodl-google-trends", InvocationType="RequestResponse", LogType="Tail")
    body = resp["Payload"].read().decode("utf-8", "replace")
    r.log("invoke %.0fs status=%s function_error=%s body=%s" % (time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError"), body[:600]))
    import base64
    tail = base64.b64decode(resp.get("LogResult") or b"").decode("utf-8", "replace").splitlines()
    for line in tail[-25:]:
        if line.strip() and not line.startswith(("START", "END")):
            r.log("   log: %s" % line.strip()[:220])
    d = json.loads(s3.get_object(Bucket=LIVE, Key="data/google-trends.json")["Body"].read())
    r.log("doc: version=%s generated_at=%s trending=%s indices_loaded=%s/%s regime=%s fear=%s pulse=%s" % (
        d.get("version"), d.get("generated_at"), d.get("n_daily_trending"), d.get("n_indices_loaded"), d.get("n_indices"),
        d.get("composite_regime"), d.get("market_fear_index"), d.get("bull_bear_pulse")))
    for k, v in (d.get("indices") or {}).items():
        r.log("   %-18s current=%s prior_7d=%s delta=%s regime=%s as_of=%s terms=%s errors=%s" % (
            k, v.get("current"), v.get("prior_7d"), v.get("delta_pp"), v.get("regime"), v.get("as_of"),
            v.get("per_term_current"), v.get("term_errors")))
    for it in (d.get("daily_trending_us") or [])[:6]:
        r.log("   trending: %s (%s) %s" % (it.get("title"), it.get("traffic_estimate"), [n.get("source") for n in it.get("news", [])][:2]))
    return d


def run(name, dry_run):
    import boto3
    from botocore.config import Config
    from ops_report import report
    cfg = Config(retries={"max_attempts": 8, "mode": "standard"}, read_timeout=330, connect_timeout=10)
    lam = boto3.client("lambda", region_name=REGION, config=cfg)
    s3 = boto3.client("s3", region_name=REGION, config=cfg)
    ev = boto3.client("events", region_name=REGION, config=cfg)
    fails = []
    with report(name) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("%s - made-up numbers: real Google Trends + switch off three random-value engines (%s)" % (
            name.split("_")[1], "DRY RUN for the switch-off" if dry_run else "APPLY"))
        if dry_run:
            d = run_trends(lam, s3, r)
            check(d.get("version") == "2.0.0", "the deployed engine is v2.0.0")
            check((d.get("n_daily_trending") or 0) > 0, "trending searches loaded from Google's feed")
            check((d.get("n_indices_loaded") or 0) > 0, "at least one search-interest index loaded (%s of %s)" % (d.get("n_indices_loaded"), d.get("n_indices")))

        r.section("B. the three engines (%s)" % ("would be held" if dry_run else "held"))
        st = json.loads(lam.invoke(FunctionName=GOV, Payload=json.dumps({"action": "status"}).encode())["Payload"].read())
        capped = set(st.get("capped") or [])
        r.log("governor mode=%s stage=%s capped=%d" % (st.get("mode"), st.get("stage"), len(capped)))
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        for fn, why in ENGINES.items():
            r.log("%s: %s" % (fn, why))
            c = lam.get_function(FunctionName=fn)
            reserved = (c.get("Concurrency") or {}).get("ReservedConcurrentExecutions")
            arn = c["Configuration"]["FunctionArn"]
            rules = ev.list_rule_names_by_target(TargetArn=arn).get("RuleNames", [])
            r.log("   reserved=%s governor_cap=%s rules=%s code=%s modified=%s" % (
                reserved, fn in capped, rules, c["Configuration"].get("CodeSha256", "")[:12], c["Configuration"]["LastModified"][:19]))
            enabled = [n for n in rules if ev.describe_rule(Name=n).get("State") == "ENABLED"]
            check(not enabled, "%s has no ENABLED EventBridge rule%s" % (fn, "" if not enabled else ": %s" % enabled))
            if dry_run:
                r.log("   would back up settings + package to s3://%s/%s/<stamp>/%s/ and ask the governor to hold it%s" % (
                    PRIVATE, BACKUP, fn, " (already CAP: nothing to do)" if fn in capped else ""))
                continue
            conf = dict(c["Configuration"])
            conf.pop("Environment", None)  # env values never leave the function; names only
            conf["env_names"] = sorted(((c["Configuration"].get("Environment") or {}).get("Variables") or {}))
            s3.put_object(Bucket=PRIVATE, Key="%s/%s/%s/configuration.json" % (BACKUP, stamp, fn),
                          Body=json.dumps({"configuration": conf, "reserved": reserved}, default=str, indent=1).encode(),
                          ServerSideEncryption="AES256")
            with urllib.request.urlopen(c["Code"]["Location"], timeout=120) as resp:
                pkg = resp.read()
            s3.put_object(Bucket=PRIVATE, Key="%s/%s/%s/package.zip" % (BACKUP, stamp, fn), Body=pkg, ServerSideEncryption="AES256")
            r.log("   backed up settings + %d-byte package to s3://%s/%s/%s/%s/" % (len(pkg), PRIVATE, BACKUP, stamp, fn))
            out = json.loads(lam.invoke(FunctionName=GOV, Payload=json.dumps(
                {"action": "hold", "function": fn, "confirm": fn, "reason": REASON}).encode())["Payload"].read())
            r.log("   governor: %s" % json.dumps(out)[:300])
            now_res = lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions")
            check(now_res == 0, "%s reserved concurrency is 0 (%s)" % (fn, now_res))

        if not dry_run:
            st2 = json.loads(lam.invoke(FunctionName=GOV, Payload=json.dumps({"action": "status"}).encode())["Payload"].read())
            missing = [fn for fn in ENGINES if fn not in set(st2.get("capped") or [])]
            check(not missing, "all three are on the governor's CAP list (manual release only)%s" % ("" if not missing else ": missing %s" % missing))
            try:
                with urllib.request.urlopen(urllib.request.Request(AGENT_URL, headers={"User-Agent": "JustHodl-Ops/1.0"}), timeout=30) as resp:
                    code, body = resp.status, resp.read()[:200]
            except urllib.error.HTTPError as e:
                code, body = e.code, (e.read() or b"")[:200]
            check(code in (429, 503), "google-trends-agent's public URL no longer serves values (HTTP %s %s)" % (code, body[:120]))
            r.log("way back for one engine: invoke %s with {\"action\":\"release_cap\",\"function\":F,\"confirm\":F,\"reason\":...}; "
                  "packages and settings under s3://%s/%s/%s/" % (GOV, PRIVATE, BACKUP, stamp))
        r.kv(engines=len(ENGINES), dry_run=dry_run)
        (r.ok if not fails else r.fail)("clean" if not fails else "%d check(s) failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(run("ops_7402_made_up_numbers_retire_dry_run", True))
