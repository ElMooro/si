#!/usr/bin/env python3
"""ops 7355 - READ-ONLY: the results evidence behind the 2026-12-11 engine audit.

Reads the grading documents (calibration, scorecard, signal backtest, prospective outcomes, calibration fleet) and
prints, per signal type or engine, only counts and rates (numbers, no prices of private holdings, no keys). Also lists
which raw indicators of the plumbing stress document are empty. Nothing is written to AWS; no function is invoked.
"""
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7355_engine_audit_results_evidence"
BUCKET = "justhodl-dashboard-live"


def clean(s, n=200):
    s = re.sub(r"https?://\S+", "<url>", str(s))
    s = re.sub(r"[A-Za-z0-9_\-]{30,}", "<tok>", s)
    return re.sub(r"\s+", " ", s).strip()[:n]


def nums(d, prefix="", out=None, depth=0):
    out = {} if out is None else out
    if depth > 2 or len(out) > 10:
        return out
    if isinstance(d, dict):
        for k, v in d.items():
            if isinstance(v, bool):
                continue
            if isinstance(v, (int, float)):
                out[prefix + k] = round(v, 3) if isinstance(v, float) else v
            elif isinstance(v, dict):
                nums(v, prefix + k + ".", out, depth + 1)
            elif isinstance(v, str) and len(v) < 24 and k in ("verdict", "grade", "status", "engine", "source", "type"):
                out[prefix + k] = v
    return out


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def load(key):
        try:
            return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
        except Exception as e:  # noqa: BLE001
            return {"_unread": type(e).__name__}

    with report(NAME) as r:
        r.heading("ops 7355 - results evidence for the engine audit (read-only)")

        for key, path in [
            ("calibration/latest.json", "accuracy_by_type"),
            ("reports/scorecard.json", "signal_scorecard"),
            ("data/calibration-fleet.json", "engines"),
            ("data/prospective-outcomes.json", "results"),
            ("data/signal-backtest.json", None),
            ("data/track-record.json", None),
            ("data/signal-scorecard.json", None),
        ]:
            doc = load(key)
            r.section(key)
            if not isinstance(doc, dict):
                r.log("not an object")
                continue
            r.log("top keys: %s" % clean(", ".join(list(doc.keys())[:30]), 400))
            r.log("top numbers: %s" % clean(json.dumps(nums({k: v for k, v in doc.items() if not isinstance(v, (list, dict))})), 400))
            body = doc.get(path) if path else None
            if body is None and not path:
                for k, v in doc.items():
                    if isinstance(v, (dict, list)) and v:
                        r.log("part %s (%s, %d)" % (k, type(v).__name__, len(v)))
                        items = list(v.items())[:40] if isinstance(v, dict) else list(enumerate(v[:40]))
                        for ik, iv in items:
                            r.log("  %s | %s" % (clean(ik, 60), clean(json.dumps(nums(iv) if isinstance(iv, dict) else iv), 260)))
                continue
            if isinstance(body, dict):
                rows = list(body.items())
            elif isinstance(body, list):
                rows = [((x.get("type") or x.get("signal") or x.get("engine") or x.get("name") or i) if isinstance(x, dict) else i, x) for i, x in enumerate(body)]
            else:
                rows = []
            r.log("rows: %d" % len(rows))
            for k, v in rows[:520]:
                r.log("%s | %s" % (clean(k, 70), clean(json.dumps(nums(v) if isinstance(v, dict) else v), 300)))

        doc = load("data/plumbing-stress.json")
        r.section("data/plumbing-stress.json raw indicators")
        raw = doc.get("raw_indicators") if isinstance(doc, dict) else None
        if isinstance(raw, dict):
            empty = []
            for k, v in raw.items():
                val = v.get("value") if isinstance(v, dict) else v
                if val in (None, "", [], {}) or (isinstance(v, dict) and all(x in (None, "", [], {}) for x in v.values())):
                    empty.append(k)
            r.log("indicators: %d, empty: %d" % (len(raw), len(empty)))
            r.log("empty: %s" % clean(", ".join(empty), 1500))
        else:
            r.log("no raw_indicators object")
        r.ok("read complete")


if __name__ == "__main__":
    main()
