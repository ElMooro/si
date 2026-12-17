#!/usr/bin/env python3
"""ops 9900 - first runs of justhodl-sell-rules 1.0.0 (Khalid, 2026-12-17 05:31 UTC: "And also we should add stratgies
about when to sell not only when to buy").

  1. deploys the engine from this commit with the deploy pipeline's own helpers (the deploy-lambdas queue is long;
     the queued deploys later find the same code), writes its daily schedule, adds it to the bucket copy of config/schedule-manifest.json
     (backed up to the private bucket first; nothing else changes)
  2. runs the engine again and again (each run fills part of its private price bank, up to about 9 minutes of
     downloads) until the test of the rules since 1996 has run, then reads back what it wrote
Writes only what the engine writes, plus the one manifest entry.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts"))

NAME = "ops_9900_sell_rules_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-sell-rules", "justhodl-sell-rules-daily"
DOC, SIG, STATE = "data/sell-rules.json", "data/sell-signals.json", "data/sell-rules/_state.json"
T0 = time.time()


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    fails = []
    with report(NAME) as r:
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=910, retries={"max_attempts": 0}))
        s3 = boto3.client("s3", region_name="us-east-1")

        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        def get(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.section("1. deploy (bridge, the deploy queue is long) and schedule")
        import _lambda_deploy_helpers as H
        import apply_direct_scheduler as S
        src = ROOT / "aws" / "lambdas" / FN
        cfg = json.loads((src / "config.json").read_text())
        if not check(H.ROLE_ARN == cfg["role_arn"], "role matches config.json"):
            sys.exit(1)
        z = H.build_zip(src / "source")
        r.log("zip %d bytes" % len(z))
        H.create_or_update_lambda(report=r, function_name=FN, zip_bytes=z, env_vars=cfg["env"], timeout=cfg["timeout"],
                                  memory=cfg["memory"], description=cfg["description"][:256], reserved_concurrency=None,
                                  create_function_url=False, ephemeral_storage=None)
        c = {}
        for _ in range(40):
            c = lam.get_function_configuration(FunctionName=FN)
            if c.get("State") == "Active" and c.get("LastUpdateStatus") in (None, "Successful"):
                break
            time.sleep(5)
        if not check(c.get("State") == "Active", "%s %s, %s MB, %s s, modified %s" % (FN, c.get("State"), c.get("MemorySize"), c.get("Timeout"), c.get("LastModified"))):
            sys.exit(1)
        sc = boto3.client("scheduler", region_name="us-east-1")
        out = S.apply(sc, cfg, c["FunctionArn"])
        r.log("scheduler %s" % json.dumps(out)[:300])
        sch = sc.get_schedule(Name=SCHED)
        check(sch.get("State") == "ENABLED", "schedule %s %s %s" % (sch.get("Name"), sch.get("ScheduleExpression"), sch.get("State")))
        try:
            raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
            m = json.loads(raw)
            if SCHED in {x.get("name") for x in m.get("schedules") or []}:
                r.ok("bucket schedule manifest already lists %s" % SCHED)
            else:
                stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                s3.put_object(Bucket=PRIV, Key="backups/sell-rules-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup in the private bucket)" % SCHED)
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

        r.section("2. runs")
        state = None
        for i in range(8):
            if time.time() - T0 > 41 * 60:
                r.warn("stopping before the workflow's time limit")
                break
            t = time.time()
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
            body = resp["Payload"].read().decode("utf-8", "replace")
            tail = base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")
            if resp.get("FunctionError"):
                check(False, "run %d failed: %s" % (i + 1, body[:1500]))
                r.log(tail[-3000:])
                sys.exit(1)
            try:
                state = json.loads(body)
            except ValueError:
                state = {"raw": body[:500]}
            r.log("run %d, %.0f s: symbols %s, series %s, behind %s, signals %s, tested %s, note %s, notes %s" % (
                i + 1, time.time() - t, state.get("symbols"), state.get("series"), state.get("behind"),
                state.get("signals"), state.get("tested"), state.get("test_note"), state.get("notes_count")))
            if state.get("tested") or (state.get("test_at") and not state.get("behind")):
                break
        if state:
            r.log("notes (first 60): %s" % json.dumps(state.get("notes"))[:2500])

        r.section("3. what it says")
        try:
            doc = get(DOC)
        except Exception as e:  # noqa: BLE001
            check(False, "no rules document yet: %s" % str(e)[:120])
            doc = None
        if doc:
            r.kv(generated=doc.get("generated_at"), window=doc.get("window"), trades=doc.get("trades"))
            r.kv(survivorship={k: v for k, v in (doc.get("survivorship") or {}).items() if k != "note"})
            hold = doc.get("hold") or {}
            r.log("hold 12 months (picks): %s" % json.dumps(hold)[:600])
            recs = doc.get("records") or {}
            for rid in doc.get("ranked") or []:
                a = ((recs.get(rid) or {}).get("all") or {})
                p = a.get("picks") or {}
                v = (recs.get(rid) or {}).get("verdict") or {}
                r.log("%-11s picks n %s mean %s vs hold %s | worst5%% %s vs %s | saved %s given up %s | verdict %s" % (
                    rid, p.get("n"), p.get("mean"), p.get("mean_hold"), p.get("cvar5"), p.get("cvar5_hold"),
                    p.get("saved"), p.get("given_up"), json.dumps(v)[:300]))
            check((doc.get("trades") or {}).get("trades", 0) > 1000, "more than a thousand buys tested")
            check(str((doc.get("window") or {}).get("from", ""))[:4] <= "1996", "test starts in 1996: %s" % (doc.get("window") or {}).get("from"))
        try:
            sig = get(SIG)
            rows = sig.get("rows") or []
            r.kv(as_of=sig.get("as_of"), members=sig.get("members"), breadth=sig.get("breadth_sp500"), rows=len(rows), pick_docs=sig.get("pick_docs"))
            check(bool(rows) and rows[0].get("t") == "SPY", "S&P 500 fund first in the signals (%s)" % (rows[0].get("t") if rows else None))
            for x in rows[:12]:
                r.log("%s %s %s | %s | fires %s" % (x.get("t"), x.get("cls"), x.get("v"), (x.get("why") or "")[:160], x.get("fire")))
            for v in ("Sell", "Watch"):
                r.log("%s examples: %s" % (v, [x.get("t") for x in rows if x.get("v") == v][:25]))
        except Exception as e:  # noqa: BLE001
            check(False, "no signals document: %s" % str(e)[:120])
        r.kv(problems=len(fails))
        if fails:
            sys.exit(1)


if __name__ == "__main__":
    main()
