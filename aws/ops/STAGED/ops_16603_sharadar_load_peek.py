"""ops 16603 (Nasdaq data task): read-only look at how far the Sharadar history load is (counts and dates only)."""
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))


def main():
    from ops_report import report
    import sharadar_bank as B
    with report("ops_16603_sharadar_load_peek") as r:
        s3 = B.s3c()
        for k, v in (B.state(s3).get("history") or {}).items():
            r.log("%s: %s" % (k, json.dumps(v)))
        d = B.get_json(s3, "sharadar-bank/sf2/m/2026-11.json.gz", {}) or {}
        ix = {c: i for i, c in enumerate(d.get("columns") or [])}
        if ix:
            for c in ("transactioncode", "securityadcode", "formtype", "isofficer", "isdirector"):
                n = {}
                for x in d["rows"]:
                    n[str(x[ix[c]])] = n.get(str(x[ix[c]]), 0) + 1
                r.log("insiders %s: %s" % (c, json.dumps(dict(sorted(n.items(), key=lambda kv: -kv[1])[:14]))))
        r.ok("read")


if __name__ == "__main__":
    main()
