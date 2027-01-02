"""ops 18501 - READ-ONLY: which declared outputs went STALE (30-54 h) by the Dec 25 11 UTC health run, and whether the
engines that own them are among the 97 moved to arm64 on Dec 24 (ops 17211) or erred since.

ops 18500 (11:20 Dec 25) read 1,473 / 116 / 186 / 23 fresh / stale / dead / missing of 1,798 - stale 71 -> 116 and fresh
engines 831 -> 812 since the Dec 24 run. Dec 24 was Christmas Eve (half session) and Dec 25 a market holiday, so engines
that write only on a session day are expected here; but Dec 24 was also the day 97 engines changed processor
(config.json "architectures": arm64) and the fleet was redeployed several times. This op separates the two:
for every output 30-54 h old it names the owner, the owner's architecture + last-modified, the owner's CloudWatch
Errors / Invocations over the last 26 h, and whether the output's own age pattern is a weekly / session-only one.

Holds nothing, invokes no engine, writes nothing to any bucket.
"""
from collections import Counter, defaultdict
from datetime import datetime, timezone, timedelta
from pathlib import Path
import concurrent.futures as cf
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

REGION = "us-east-1"
LIVE = "justhodl-dashboard-live"
LO_H, HI_H = 30.0, 54.0
LOOKBACK_H = 26
LONG_TOKEN = re.compile(r"[A-Za-z0-9_\-+/=]{28,}")


def redact(line):
    return LONG_TOKEN.sub(lambda m: m.group(0) if ("-" in m.group(0) or "_" in m.group(0)) and not any(c.isdigit() for c in m.group(0)) else "***", str(line))


def is_stale(age):
    return age is not None and LO_H <= age < HI_H


def selftest():
    assert is_stale(31) and not is_stale(29) and not is_stale(54) and not is_stale(None)
    assert "***" in redact("x" + "A1" * 20)


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report

    selftest()
    cfg = Config(retries={"max_attempts": 6, "mode": "standard"}, connect_timeout=10, read_timeout=60, max_pool_connections=48)
    s3 = boto3.client("s3", region_name=REGION, config=cfg)
    lam = boto3.client("lambda", region_name=REGION, config=cfg)
    cw = boto3.client("cloudwatch", region_name=REGION, config=cfg)
    now = datetime.now(timezone.utc)

    def head(key):
        try:
            h = s3.head_object(Bucket=LIVE, Key=key)
            return key, (now - h["LastModified"]).total_seconds() / 3600
        except Exception:  # noqa: BLE001
            return key, None

    def fn_conf(fn):
        try:
            c = lam.get_function_configuration(FunctionName=fn)
            return fn, {"arch": ",".join(c.get("Architectures") or []), "modified": (c.get("LastModified") or "")[:16],
                        "state": c.get("State"), "last_update": c.get("LastUpdateStatus")}
        except Exception as exc:  # noqa: BLE001
            return fn, {"error": type(exc).__name__}

    def metrics(fn):
        out = {}
        try:
            for name in ("Errors", "Invocations"):
                resp = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=name, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                                StartTime=now - timedelta(hours=LOOKBACK_H), EndTime=now, Period=LOOKBACK_H * 3600, Statistics=["Sum"])
                out[name.lower()] = int(sum(p["Sum"] for p in resp.get("Datapoints") or []))
        except Exception as exc:  # noqa: BLE001
            out["error"] = type(exc).__name__
        return fn, out

    with report("ops_18501_stale_after_arm64") as r:
        r.heading("ops 18501 - STALE (30-54 h) declared outputs on %s, their owners' processor and errors since %d h (read-only)" % (now.date(), LOOKBACK_H))
        manifest = json.loads((ROOT / "engine-manifest.json").read_text(encoding="utf-8"))
        owners = defaultdict(set)
        for e in manifest["engines"]:
            for k in e.get("keys") or []:
                if isinstance(k, str) and k.startswith("data/"):
                    owners[k].add(e["engine"])
        keys = sorted(owners)
        ages = {}
        with cf.ThreadPoolExecutor(max_workers=24) as ex:
            for key, age in ex.map(head, keys):
                ages[key] = age
        stale = sorted(((k, a) for k, a in ages.items() if is_stale(a)), key=lambda kv: kv[1])
        r.log("%d declared outputs; %d STALE (30-54 h) now (ops 18500 at 11:20 read 116; ops 17109 on Dec 24 read 71)" % (len(keys), len(stale)))
        by_engine = defaultdict(list)
        for k, a in stale:
            for e in owners[k]:
                by_engine[e].append((k, a))
        fns = sorted(by_engine)
        r.log("%d owner engines" % len(fns))

        r.section("A. owners: processor, last modified, errors / invocations last %d h" % LOOKBACK_H)
        confs, mets = {}, {}
        with cf.ThreadPoolExecutor(max_workers=12) as ex:
            for fn, c in ex.map(fn_conf, fns):
                confs[fn] = c
            for fn, m in ex.map(metrics, fns):
                mets[fn] = m
        arch_count = Counter(confs[f].get("arch", "?") for f in fns)
        moved_dec24 = [f for f in fns if confs[f].get("arch") == "arm64" and confs[f].get("modified", "") >= "2026-12-24"]
        erred = [f for f in fns if (mets[f].get("errors") or 0) > 0]
        silent = [f for f in fns if mets[f].get("invocations") == 0]
        r.log("owners by processor: %s | arm64 and modified since Dec 24: %d | with Errors > 0 in %d h: %d | with 0 invocations in %d h: %d" % (
            dict(arch_count), len(moved_dec24), LOOKBACK_H, len(erred), LOOKBACK_H, len(silent)))
        for fn in sorted(fns, key=lambda f: (-(mets[f].get("errors") or 0), f)):
            c, m = confs[fn], mets[fn]
            outs = by_engine[fn]
            flag = ""
            if (m.get("errors") or 0) > 0:
                flag += " [ERRORS]"
            if m.get("invocations") == 0:
                flag += " [NOT INVOKED]"
            if fn in moved_dec24:
                flag += " [arm64 Dec 24]"
            r.log("  %s%s: %s modified %s %s/%s | errors %s inv %s | %d stale output(s) %.0f-%.0f h: %s" % (
                fn.replace("justhodl-", ""), flag, c.get("arch", c.get("error")), c.get("modified"), c.get("state"), c.get("last_update"),
                m.get("errors", m.get("error")), m.get("invocations", "-"), len(outs), min(a for _, a in outs), max(a for _, a in outs),
                ", ".join(k for k, _ in outs[:4])))
        r.kv(stale_outputs=str(len(stale)), owner_engines=str(len(fns)), owners_arm64_dec24=str(len(moved_dec24)),
             owners_with_errors=str(len(erred)), owners_not_invoked=str(len(silent)),
             erred_list=",".join(f.replace("justhodl-", "") for f in erred)[:600],
             arm64_erred=",".join(f.replace("justhodl-", "") for f in erred if f in moved_dec24)[:400] or "none")

        r.section("B. reading")
        arm_err = [f for f in erred if f in moved_dec24]
        if arm_err:
            r.warn("%d engine(s) moved to arm64 on Dec 24 own a stale output AND erred since: %s - a candidate for the processor change (a build session's call: "
                   "config.json architectures back to x86_64 for that engine, or ops_17211_cheaper_processors.py --undo)" % (len(arm_err), ", ".join(arm_err)))
        else:
            r.log("no engine moved to arm64 on Dec 24 both owns a stale output and erred since - the stale rise is not the processor change")
        if erred:
            r.warn("%d owner engine(s) erred in the last %d h (any processor): %s" % (len(erred), LOOKBACK_H, ", ".join(f.replace("justhodl-", "") for f in erred)))
        if silent:
            r.log("%d owner engine(s) were not invoked at all in %d h (schedule gaps, weeklies, holiday-gated or disabled triggers): %s" % (
                len(silent), LOOKBACK_H, ", ".join(f.replace("justhodl-", "") for f in silent)[:1500]))
        r.ok("stale outputs %d across %d engines; arm64+erred %d; erred %d; not invoked %d" % (len(stale), len(fns), len(arm_err), len(erred), len(silent)))
    sys.exit(0)


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
        print("selftest ok")
    else:
        main()
