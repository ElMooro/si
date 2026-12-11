#!/usr/bin/env python3
"""ops 7471 - APPLY ONCE: every-asset smart money footprints (justhodl-smart-money-footprints 1.1.0) go live.

Khalid, 2026-12-11 20:22 UTC: "You should expand it to include etfs, gold, silver, metal, crypto, etfs inflows and
outflows , leverage and every asset".

  A. the function runs the repository's code byte for byte (waits for the deploy)
  B. the published footprint files are backed up privately
  C. a dry run (writes nothing); only when it is sound, with the leverage panel's cycle and margin debt read,
     does the engine run for real
  D. the new public files are checked, read as a stranger would: assets.json, etfs.json, t/GLD.json and the main
     document's assets block
  E. the bucket's engine list is refreshed when only this engine's entry changed (previous copy backed up)

NEVER re-run as a check: the browser proof (ops 7472) is the read-only check.
"""
from datetime import datetime, timezone
from pathlib import Path
import io
import json
import re
import sys
import time
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7471_smart_money_assets_live"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FP = "justhodl-smart-money-footprints"
FILES = ("lambda_function.py", "fp_build.py", "fp_assets.py")
ENGINES = "data/engine-manifest.json"
BASE = "data/smart-money-footprints"
BACKUP = ("data/smart-money-footprints.json", BASE + "/stocks.json", BASE + "/history.json")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?<![\d.])\d{12}(?![\d.])", "<account>", text)
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def stranger(key):
    try:
        with urllib.request.urlopen(urllib.request.Request("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        def doc(key):
            return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())

        r.heading("ops 7471 - every-asset smart money footprints go live (apply once)")
        r.section("A. the deployed code")
        same, deadline = False, time.time() + 1200
        while time.time() < deadline:
            try:
                info = lam.get_function(FunctionName=FP)
                with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:     # signed address: never logged
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                held = set(z.namelist())
                same = all(n in held and z.read(n) == (ROOT / "aws/lambdas" / FP / "source" / n).read_bytes() for n in FILES)
                if same and info["Configuration"].get("State") == "Active" and info["Configuration"].get("LastUpdateStatus") in (None, "Successful"):
                    break
            except Exception as e:  # noqa: BLE001
                r.log("not readable yet: %s" % type(e).__name__)
            time.sleep(30)
        if not check(same, "%s runs the repository's code byte for byte (%s)" % (FP, ", ".join(FILES))):
            r.fail("nothing was changed and nothing was run")
            r.kv(status="RED")
            sys.exit(1)

        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        r.section("B. private backup")
        for key in BACKUP:
            try:
                body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
                s3.put_object(Bucket=PRIVATE, Key="backups/smart-money-assets-%s/%s" % (stamp, key.replace("/", "__")), Body=body, ContentType="application/json")
                r.log("backed up %s (%d bytes)" % (key, len(body)))
            except Exception as e:  # noqa: BLE001
                check(False, "%s could not be backed up (%s): nothing run" % (key, type(e).__name__))
                r.kv(status="RED")
                sys.exit(1)
        r.ok("published files backed up under backups/smart-money-assets-%s" % stamp)

        r.section("C. dry run, then the real run")
        t0 = time.time()
        resp = lam.invoke(FunctionName=FP, InvocationType="RequestResponse", Payload=json.dumps({"dry_run": True, "trigger": "ops-7471-dry"}).encode())
        dry = json.loads(resp["Payload"].read() or b"{}")
        r.log("dry run %.0f s; function error %s" % (time.time() - t0, resp.get("FunctionError")))
        for s in dry.get("sources") or []:
            r.log("   source %s: used %s, %s days old%s" % (s[0], s[1], s[2], "" if s[1] else " (%s)" % s[3]))
        lev = dry.get("leverage") or {}
        r.log("   leverage %s" % clean(json.dumps(lev))[:1200])
        r.log("   ETFs %s" % json.dumps(dry.get("etfs")))
        scored = [m for m in dry.get("markets") or [] if m[1] is not None]
        used = {s[0]: s[1] for s in dry.get("sources") or []}
        sound = (not resp.get("FunctionError") and (dry.get("stocks") or 0) >= 1500 and (dry.get("etf_files") or 0) >= 1000 and len(scored) >= 30
                 and all(used.get(k) for k in ("tape", "inst13f", "etf_funds", "cot", "lev"))
                 and (lev.get("cycle") or {}).get("score") is not None and (lev.get("margin_debt") or {}).get("latest_b") is not None)
        if not check(sound, "the dry run is sound: %s stocks, %s ETF files, %d markets scored, leverage cycle %s, margin debt $%sB"
                     % (dry.get("stocks"), dry.get("etf_files"), len(scored), (lev.get("cycle") or {}).get("score"), (lev.get("margin_debt") or {}).get("latest_b"))):
            r.log(clean(json.dumps(dry))[:2000])
            r.kv(status="RED")
            sys.exit(1)
        t0 = time.time()
        resp = lam.invoke(FunctionName=FP, InvocationType="RequestResponse", Payload=json.dumps({"trigger": "ops-7471-first-run"}).encode())
        out = json.loads(resp["Payload"].read() or b"{}")
        r.log("real run %.0f s; function error %s; answer %s" % (time.time() - t0, resp.get("FunctionError"), clean(json.dumps(out))[:600]))
        check(not resp.get("FunctionError") and (out.get("etfs") or 0) >= 1000, "the real run published %s stocks and %s ETFs; %s stock signals and %s asset signals logged"
              % (out.get("stocks"), out.get("etfs"), out.get("signals"), out.get("asset_signals")))

        r.section("D. the public files")
        try:
            d = doc("data/smart-money-footprints.json")
            a = doc(BASE + "/assets.json")
            e = doc(BASE + "/etfs.json")
            g = doc(BASE + "/t/GLD.json")
            mk = {m.get("id"): m for m in a.get("markets") or []}
            check(d.get("version") == "1.1.0" and d.get("assets") and len(mk) >= 50 and len(e.get("rows") or []) >= 1000 and g.get("score") is not None,
                  "published: main doc %s with an assets block; %d markets; %d ETFs in the table; GLD %s %s"
                  % (d.get("version"), len(mk), len(e.get("rows") or []), g.get("score"), g.get("verdict")))
            for i in ("gold", "silver", "platinum", "copper", "crude", "bitcoin", "ether", "sp500", "nasdaq", "ust_30y", "tbills", "dollar", "vix"):
                m = mk.get(i)
                if m:
                    r.log("   %s: %s %s; %s" % (m.get("name"), m.get("score"), m.get("verdict"), "; ".join("%s %s" % (k, (v or {}).get("why")) for k, v in (m.get("legs") or {}).items())[:400]))
            r.log("   classes: %s" % ", ".join("%s %s" % (c.get("label") or c.get("id"), c.get("mean")) for c in a.get("classes") or []))
            r.log("   ETF summary: %s" % json.dumps(a.get("etf_summary")))
            r.log("   flows: %s" % clean(json.dumps(a.get("flows")))[:800])
            lv = a.get("leverage") or {}
            r.log("   leverage: cycle %s; margin debt %s; treasury shorts %s; stale %s" % (json.dumps(lv.get("cycle")), json.dumps({k: v for k, v in (lv.get("margin_debt") or {}).items() if k != "history"}),
                                                                                       lv.get("treasury_shorts_usd"), lv.get("stale")))
            for b, rows in (a.get("etf_boards") or {}).items():
                r.log("   board %s: %s" % (b, ", ".join(str(x.get("t") if isinstance(x, dict) else x[0]) for x in (rows or [])[:10])))
            for key in ("data/smart-money-footprints.json", BASE + "/assets.json", BASE + "/etfs.json", BASE + "/t/GLD.json", BASE + "/t/IBIT.json", BASE + "/history.json"):
                check(stranger(key) == 200, "a stranger can read %s: 200" % key)
        except Exception as ex:  # noqa: BLE001
            check(False, "the published files could not be read: %s %s" % (type(ex).__name__, str(ex)[:200]))

        r.section("E. the bucket's engine list")
        try:
            body = (ROOT / "engine-manifest.json").read_bytes()
            old_raw = s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read()

            def entries(raw):
                e = json.loads(raw)["engines"]
                return e if isinstance(e, dict) else {x.get("engine"): x for x in e}
            mine, old = entries(body), entries(old_raw)
            differ = sorted(k for k in set(mine) | set(old) if mine.get(k) != old.get(k))
            if old_raw == body:
                r.log("the bucket's engine list is already the repository's")
            elif differ == [FP]:
                s3.put_object(Bucket=PRIVATE, Key="backups/engine-manifest/%s/engine-manifest.before.json" % stamp, Body=old_raw, ContentType="application/json")
                s3.put_object(Bucket=BUCKET, Key=ENGINES, Body=body, ContentType="application/json", CacheControl="max-age=900")
                check(s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read() == body, "the bucket's engine list now carries the footprints' new description (previous copy backed up)")
            else:
                r.warn("the bucket's engine list differs in more than this engine (%s): left as it is" % differ[:6])
        except Exception as ex:  # noqa: BLE001
            r.warn("the bucket's engine list was not refreshed: %s" % type(ex).__name__)

        r.section("Verdict")
        r.kv(status="RED" if fails else "GREEN")
        if fails:
            r.fail("%d check(s) failed" % len(fails))
            sys.exit(1)
        r.ok("every-asset smart money footprints are live")


if __name__ == "__main__":
    main()
