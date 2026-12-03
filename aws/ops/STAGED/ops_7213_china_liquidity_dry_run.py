#!/usr/bin/env python3
"""ops 7213 - DRY RUN of justhodl-china-liquidity with its repaired transport, on today's real sources.

The engine's own code (repository) is run here once, end to end, through its own recording store - the same path
the Lambda takes - with every write caught in memory: nothing reaches the bucket, public or private. It asks the
providers it always asks (FRED, DBnomics, the PBoC's site, the /gov edge): one extra set of requests today, disclosed.

Reported: whether the run now completes; its requests in order and how long they took against the run's limits
(80 s of asking, 64 recorded requests, 95 s to the last write); what the transport declined to ask; and the public
figures of the document it would publish beside the one published on 2026-11-12.

The FRED key is read from the function's configuration into memory only; no address carrying it is ever logged.
Nothing is written; no function is invoked. Re-runnable (each run asks the providers again).
"""
from pathlib import Path
import hashlib
import importlib.util
import io
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7213_china_liquidity_dry_run"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-china-liquidity"
SRC = ROOT / "aws" / "lambdas" / FN / "source"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|key=|secret=|password=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{28,}\b"), "<long token>"),
         (re.compile(r"\b\d{12}\b"), "<account>")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text.replace("\n", " ").strip()


class Caught:
    """Reads fall through to the bucket; every write stays in memory and is served back from there."""

    def __init__(self, real):
        self.real, self.mem = real, {}

    def get_object(self, **kw):
        key = kw.get("Key")
        if key in self.mem:
            raw = self.mem[key]
            return {"Body": io.BytesIO(raw), "ContentLength": len(raw), "ETag": '"%s"' % hashlib.md5(raw).hexdigest()}
        return self.real.get_object(**kw)

    def put_object(self, **kw):
        self.mem[kw["Key"]] = kw["Body"]
        return {}


def main():
    import boto3
    from ops_report import report
    real = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7213 - the China liquidity engine with its repaired transport, on today's sources (dry run)")
        key = ((lam.get_function_configuration(FunctionName=FN).get("Environment") or {}).get("Variables") or {}).get("FRED_API_KEY") or ""
        r.log("FRED key present in the function's configuration: %s (held in memory only)" % bool(key))
        sys.path.insert(0, str(SRC))
        spec = importlib.util.spec_from_file_location("china_now", str(SRC / "lambda_function.py"))
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        import china_store as store
        db = Caught(real)
        module.s3, module.FRED_KEY = db, key
        module._NOT_ASKED.update({k: 0 for k in module._NOT_ASKED})

        r.section("A. the run")
        t0 = time.monotonic()
        result, failure = None, None
        try:
            result = store.run(module, {}, None)
        except Exception as e:  # noqa: BLE001
            failure = getattr(e, "research_failure", None) or {"exception_class": type(e).__name__}
        took = time.monotonic() - t0
        if result is not None:
            r.log("completed in %.0f s: %s" % (took, json.dumps(result)))
        else:
            safe = {k: failure.get(k) for k in ("stage", "exception_class", "reason", "retained_attempts", "staged_outputs")}
            r.log("REFUSED after %.0f s: %s" % (took, clean(json.dumps(safe))))
        r.log("declined by the transport (never asked): %s" % json.dumps(module._NOT_ASKED, sort_keys=True))
        if key and any(key.encode() in raw for raw in db.mem.values() if isinstance(raw, bytes)):
            r.fail("the key appears in a caught write")
            return

        head = None
        try:
            head = json.loads(db.mem[store.HEAD]) if store.HEAD in db.mem else None
        except Exception:  # noqa: BLE001
            head = None
        plan = None
        if head:
            ref = (head.get("publication_context") or {}).get("manifest") or {}
            try:
                plan = json.loads(db.mem[ref.get("key")])
            except Exception:  # noqa: BLE001
                plan = None
        attempts = (plan or {}).get("http_attempts") or []
        if not attempts:        # a refused run keeps its request records as separate small objects
            for k, raw in db.mem.items():
                if k.startswith(store.PRIVATE) and len(raw) < 6000:
                    try:
                        doc = json.loads(raw)
                    except Exception:  # noqa: BLE001
                        continue
                    if isinstance(doc, dict) and isinstance(doc.get("request"), dict):
                        attempts.append(doc)
            attempts.sort(key=lambda d: str(d.get("requested_at")))

        r.section("B. its requests, in order")
        first = attempts[0].get("requested_at") if attempts else None
        hosts, status = {}, {}
        for i, d in enumerate(attempts, 1):
            q = d.get("request") or {}
            p = q.get("parameters") or {}
            what = p.get("series_id") or str(p.get("u") or "").replace("https://www.pbc.gov.cn", "")
            label = "%s %s" % (d.get("status"), d.get("http_status") or "")
            hosts[q.get("source_host")] = hosts.get(q.get("source_host"), 0) + 1
            status[label.strip()] = status.get(label.strip(), 0) + 1
            r.log("  %2d. %s  %-50s %-46s -> %s" % (i, str(d.get("requested_at"))[11:19], clean(str(q.get("endpoint")).replace("https://", ""))[:50], clean(what)[:46], label.strip()))
        r.log("%d requests recorded (the run is refused at 64): by source %s; by outcome %s" % (len(attempts), hosts, status))
        if first and attempts:
            from datetime import datetime
            span = (datetime.fromisoformat(attempts[-1]["requested_at"]) - datetime.fromisoformat(first)).total_seconds()
            r.log("first to last request: %.0f s (asking stops at 80 s; the last write must begin before 95 s); whole run %.0f s" % (span, took))

        r.section("C. what it would publish, beside the document of 2026-11-12")
        try:
            old = json.loads(real.get_object(Bucket=BUCKET, Key=store.HEAD)["Body"].read())
        except Exception:  # noqa: BLE001
            old = {}

        def figures(doc):
            tsf = doc.get("tsf") or {}
            cn = tsf.get("pboc_cn") or {}
            en = (tsf.get("pboc_afre") or tsf.get("afre") or {})
            return {
                "generated_at": str(doc.get("generated_at"))[:19], "regime": doc.get("regime"),
                "m1_yoy_pct": (doc.get("money") or {}).get("m1_yoy_pct"), "m2_yoy_pct": (doc.get("money") or {}).get("m2_yoy_pct"),
                "credit_impulse_pp": (doc.get("credit_impulse") or {}).get("value_pp"),
                "copper_yoy_pct": (doc.get("dr_copper") or {}).get("copper_yoy_pct"),
                "cn_flow_period": cn.get("period"), "cn_flow_trn_cny": cn.get("flow_trn_cny"), "cn_yoy_delta_trn": cn.get("yoy_delta_trn"),
                "cn_via": cn.get("via"), "cn_error": cn.get("error"), "cn_title": str(cn.get("title"))[:60],
                "en_report": str((en.get("latest_report") or {}).get("title"))[:70] if isinstance(en, dict) else None,
                "series_reviewed": len(((doc.get("measurement_review") or {}).get("series")) or {}),
            }
        a, b = figures(old), figures(head or {})
        for field in a:
            r.log("    %-20s published 11-12: %-34s today: %s" % (field, clean(a[field])[:34], clean(b[field])[:60] if head else "-"))
        if head:
            r.log("top-level fields: %d (published: %d); gone: %s; new: %s" % (len(head), len(old), sorted(k for k in old if k not in head) or "none", sorted(k for k in head if k not in old) or "none"))
            for k in (store.HEAD, store.KEYS[1], store.KEYS[2]):
                r.log("    %-40s %s B" % (k, format(len(db.mem.get(k, b"")), ",")))
        r.kv(completed=result is not None, seconds=round(took), requests=len(attempts), off_site_not_asked=module._NOT_ASKED.get("off_site"),
             gone_at_edge=module._NOT_ASKED.get("gone_at_edge"), out_of_time=module._NOT_ASKED.get("out_of_time"), no_room=module._NOT_ASKED.get("no_room"),
             caught_writes=len(db.mem))
        if result is not None and took < 95 and len(attempts) < 64:
            r.ok("the run completes on today's pages; nothing was written")
        elif result is not None:
            r.warn("the run completes, close to a limit")
        else:
            r.fail("the run is still refused")


if __name__ == "__main__":
    main()
