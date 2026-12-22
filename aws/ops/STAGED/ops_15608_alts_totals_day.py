#!/usr/bin/env python3
"""ops 15608 - Altcoins against Bitcoin rewritten with CoinMarketCap's totals on the day they close (Khalid, 2026-12-22).
The history rows are stamped 00:00 UTC, the end of the day before.  Runs justhodl-alts-vs-btc 1.0.1's code once from the runner while the
engine waits in the deploy queue, then measures the day-to-day noise in the share outside the ten largest coins. Prints no keys."""
from datetime import date, timedelta
from pathlib import Path
import json
import os
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_15608_alts_totals_day"


def main():
    import boto3
    import gzip
    from ops_report import report
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
        s3 = boto3.client("s3", region_name="us-east-1")

        def doc(k):
            raw = s3.get_object(Bucket="justhodl-dashboard-live", Key=k)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        q = doc("data/warm/provider-bank/cmc/global-metrics-historical/latest.json.gz")["data"]["quotes"]
        r.log("stamps: %s" % [x["timestamp"] for x in q[-3:]])
        fn = "justhodl-alts-vs-btc"
        env = dict(os.environ, PYTHONPATH="%s:%s" % (ROOT / "aws" / "lambdas" / fn / "source", ROOT / "aws" / "shared"), AWS_DEFAULT_REGION="us-east-1")
        p = subprocess.run([sys.executable, "-c", "import json, lambda_function as L; print('OUT ' + json.dumps(L.lambda_handler({}, None), default=str))"],
                           env=env, capture_output=True, text=True, timeout=1200)
        out = [x for x in p.stdout.splitlines() if x.startswith("OUT ")]
        check(p.returncode == 0 and out, out[-1][:900] if out else p.stderr[-900:])
        h, d = doc("data/alts-vs-btc/history.json")["s"], doc("data/alts-vs-btc.json")
        r.log("version %s, written %s" % (d["version"], d["generated_at"]))

        def un(k):
            s = h[k]
            t = date.fromisoformat(s["d0"])
            return dict([tuple(x) for x in s["w"]] + [((t + timedelta(i)).isoformat(), v) for i, v in enumerate(s["d"])])
        for k in ("others.d", "altdom", "risk", "asm", "total", "btc.d", "stable.d", "btc.d10"):
            s = un(k)
            v = [s[x] for x in sorted(s) if x >= "2023-02" and s[x] is not None]
            m = sorted(abs(b - a) for a, b in zip(v, v[1:]))
            r.log("%s: middle day-to-day move %.4g, largest %.4g, last %.5g; %s" % (k, m[len(m) // 2], m[-1], v[-1], json.dumps({x: s.get(x) for x in (
                "2017-12-31", "2019-01-06", "2021-12-26", "2023-08-15", "2024-05-15", "2025-06-15", "2025-12-15", "2026-06-15", "2026-11-15", "2026-12-21")})))
            if k == "others.d":
                check(m[len(m) // 2] < 0.25, "the share outside the ten largest moves %.2f points on a middle day (1.51 before)" % m[len(m) // 2])
        c = doc("data/warm/alts-vs-btc/cryptocap.json.gz")["days"]
        r.log(json.dumps({k: [len(v), v[0], v[-1]] for k, v in c.items()}))
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
