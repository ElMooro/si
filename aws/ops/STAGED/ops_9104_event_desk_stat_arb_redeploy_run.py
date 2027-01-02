#!/usr/bin/env python3
"""ops 9104 - bridge deploy and second runs (event desk 1.0.1: tender bidders dropped by the filing header, cash + one share terms, simple carry, terms far from the price left out; pairs 1.0.1 record dates) of justhodl-event-desk and justhodl-stat-arb while the deploy-lambdas
queue is ~15 runs long (Khalid, 2026-12-17 05:06 UTC: "I like these build all of them", items 8 and 9).

  1. creates or updates both functions from aws/lambdas/<fn> with the shared helper (config.json values: python3.12,
     2048 MB, 900 s, lambda-execution-role) and writes their schedules with the deploy pipeline's own
     scripts/apply_direct_scheduler.py, so the queued deploys later find functions whose schedules already match
     config.json and simply update them; adds the two schedules to the bucket copy of config/schedule-manifest.json
     (backup in the private bucket first).
  2. runs both engines (asynchronous invoke, polled in S3) and prints what they wrote, as ops 9101 does.
No presigned links or keys are printed. Undo: delete the two functions and schedules."""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts"))

NAME = "ops_9104_event_desk_stat_arb_redeploy_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
ENGINES = [("justhodl-stat-arb", "justhodl-stat-arb-daily", "data/stat-arb.json"),
           ("justhodl-event-desk", "justhodl-event-desk-daily", "data/event-desk.json")]
T0 = time.time()


def main():
    import boto3
    from ops_report import report
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        lam = boto3.client("lambda", region_name="us-east-1")
        s3 = boto3.client("s3", region_name="us-east-1")
        logs = boto3.client("logs", region_name="us-east-1")
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        r.section("1. deploys and schedules")
        import _lambda_deploy_helpers as H
        import apply_direct_scheduler as S
        sc = boto3.client("scheduler", region_name="us-east-1")
        for fn, sched, _ in ENGINES:
            src_dir = ROOT / "aws" / "lambdas" / fn
            cfg = json.loads((src_dir / "config.json").read_text())
            if not check(H.ROLE_ARN == cfg["role_arn"], "%s role matches config.json" % fn):
                sys.exit(1)
            z = H.build_zip(src_dir / "source")
            r.log("%s zip %d bytes" % (fn, len(z)))
            H.create_or_update_lambda(report=r, function_name=fn, zip_bytes=z, env_vars=cfg["env"], timeout=cfg["timeout"],
                                      memory=cfg["memory"], description=cfg["description"][:256], reserved_concurrency=None,
                                      create_function_url=False, ephemeral_storage=None)
            for _ in range(30):
                c = lam.get_function_configuration(FunctionName=fn)
                if c.get("State") == "Active" and c.get("LastUpdateStatus") in (None, "Successful"):
                    break
                time.sleep(5)
            check(c.get("State") == "Active", "%s %s, %s MB, %s s, modified %s" % (fn, c.get("State"), c.get("MemorySize"), c.get("Timeout"), c.get("LastModified")))
            out = S.apply(sc, cfg, c["FunctionArn"])
            r.log("%s scheduler %s" % (fn, json.dumps(out)[:300]))
            sch = sc.get_schedule(Name=sched)
            check(sch.get("State") == "ENABLED", "schedule %s %s %s" % (sched, sch.get("ScheduleExpression"), sch.get("State")))
        try:
            raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
            m = json.loads(raw)
            have = {x.get("name") for x in m.get("schedules") or []}
            add = [s for _, s, _ in ENGINES if s not in have]
            if add:
                s3.put_object(Bucket=PRIV, Key="backups/event-desk-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                for s in add:
                    m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == s))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup backups/event-desk-%s/ in the private bucket)" % (", ".join(add), stamp))
            else:
                r.ok("bucket schedule manifest already lists both")
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

        r.section("2. runs")
        t1 = time.time()
        for fn, _, _ in ENGINES:
            lam.invoke(FunctionName=fn, InvocationType="Event", Payload=b"{}")
        docs = {}
        while time.time() - t1 < 16 * 60 and len(docs) < len(ENGINES):
            for fn, _, key in ENGINES:
                if fn in docs:
                    continue
                try:
                    if s3.head_object(Bucket=BUCKET, Key=key)["LastModified"].timestamp() > t1:
                        docs[fn] = json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
                except Exception:  # noqa: BLE001
                    pass
            time.sleep(20)
        for fn, _, key in ENGINES:
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=int(t1 * 1000) - 5000)["events"]
                for e in ev[-30:]:
                    msg = e["message"].strip()
                    if msg.startswith("REPORT") or (msg and not msg.startswith(("START", "END", "INIT_START"))):
                        r.log("%s log: %s" % (fn, msg[:700]))
            except Exception as e:  # noqa: BLE001
                r.log("%s logs not read: %s" % (fn, str(e)[:80]))
            check(fn in docs, "%s wrote %s" % (fn, key))

        sa = docs.get("justhodl-stat-arb")
        if sa:
            r.section("stat-arb")
            r.log("reading: %s" % sa.get("reading"))
            r.log("counts %s kinds %s universe %s as_of %s notes %s" % (sa.get("counts"), sa.get("kinds"), sa.get("universe"), sa.get("as_of"), sa.get("notes")))
            r.log("record_all %s" % json.dumps(sa.get("record_all"))[:400])
            ix = sa.get("index_row") or {}
            r.log("index row: %s" % json.dumps({k: ix.get(k) for k in ("a", "b", "z", "half_life", "adf_t", "state", "since", "sessions", "record")})[:500])
            for b in (sa.get("board") or [])[:14]:
                r.log("board %s %s~%s z %s hl %s adf %s %s rate %s" % (b["kind"], b["a"], b["b"], b["z"], b["half_life"], b["adf_t"], b["state"], (b.get("record") or {}).get("rate")))
            ys = sa.get("years") or []
            r.log("years %d first %s last %s" % (len(ys), ys[0] if ys else None, ys[-1] if ys else None))
            r.log("heat sectors %d, first %s cells %d" % (len(sa.get("heat") or []), (sa.get("heat") or [{}])[0].get("sector"), len((sa.get("heat") or [{}])[0].get("cells") or [])))
            check(len(sa.get("rows") or []) > 500 and (ys and ys[0]["year"] == "1996"), "stat-arb: %d spreads, years from %s" % (len(sa.get("rows") or []), ys[0]["year"] if ys else None))
            try:
                st = json.loads(s3.get_object(Bucket=BUCKET, Key="data/stat-arb/_state.json")["Body"].read())
                r.log("state %s" % json.dumps(st)[:400])
            except Exception:  # noqa: BLE001
                pass
        ed = docs.get("justhodl-event-desk")
        if ed:
            r.section("event desk")
            r.log("reading: %s" % ed.get("reading"))
            r.log("summary %s" % json.dumps(ed.get("summary")))
            r.log("notes %s" % ed.get("notes"))
            for d in (ed.get("deals") or [])[:40]:
                r.log("deal %s%s <- %s (%s) %s cash %s ratio %s px %s acqpx %s offer %s spread %s ann %s odds %s close %s/%s unaff %s %s/%s via %s %s flags %s" % (
                    d["target"], "*" if d["sp500"] else "", d.get("acquirer"), (d.get("acquirer_name") or "")[:30], d["kind"], d.get("cash"), d.get("ratio"),
                    d["price"], d.get("acquirer_price"), d.get("offer_value"), d.get("spread_pct"), d.get("annualized_pct"), d.get("implied_odds_pct"),
                    d.get("expected_close"), d.get("close_basis"), d.get("unaffected_date"), d.get("unaffected_price"), d.get("unaffected_basis"),
                    d.get("terms_form"), d.get("terms_filed"), d.get("flags")))
            for d in (ed.get("not_priced") or [])[:40]:
                r.log("not priced %s %s %s %s" % (d["target"], (d.get("target_name") or "")[:30], d.get("forms"), d.get("why")))
            r.log("board %s" % json.dumps(ed.get("board")))
            r.log("index candidates %d: %s" % (len(ed.get("index_candidates") or []), [(c["ticker"], c.get("mcap_bn"), c.get("passes_profit_rule")) for c in (ed.get("index_candidates") or [])[:12]]))
            ix = ed.get("index") or {}
            r.log("index years %d, effect years %s, coverage %s, typical %s" % (len(ix.get("years") or []), [(y["year"], y["n"], y["run_in_pct"], y["after_pct"]) for y in (ix.get("effect_years") or [])][-12:], ix.get("effect_coverage"), ix.get("typical_recent")))
            r.log("recent changes %s" % [(x["date"], x["added"], x["removed"]) for x in (ix.get("recent") or [])[:10]])
            r.log("years %s" % [(y["year"], y.get("mergers"), y.get("tenders"), y.get("mergers_yoy_pct"), y.get("arb_etf_pct"), y.get("spy_pct"), y.get("sp500_added")) for y in (ed.get("years") or [])][-8:])
            r.log("spinoffs fresh %d seasoned %d pending %d; stakes %d sp500 stakes %d" % (len(ed["spinoffs"]["fresh"]), len(ed["spinoffs"]["seasoned"]), len(ed["spinoffs"]["pending"]), len(ed.get("stakes") or []), len(ed.get("sp500_stakes") or [])))
            check((ed.get("summary") or {}).get("priced", 0) >= 10, "event desk priced %s deals" % (ed.get("summary") or {}).get("priced"))
            try:
                st = json.loads(s3.get_object(Bucket=BUCKET, Key="data/event-desk/_state.json")["Body"].read())
                r.log("state %s" % json.dumps(st)[:500])
            except Exception:  # noqa: BLE001
                pass
        if fails:
            r.log("%d problems" % len(fails))


if __name__ == "__main__":
    main()
