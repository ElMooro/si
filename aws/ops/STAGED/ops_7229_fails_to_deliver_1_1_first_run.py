#!/usr/bin/env python3
"""ops 7229 - APPLY ONCE: the first run of justhodl-fails-to-deliver 1.1.0.

1.1.0 (deployed by the commit before this run) sets aside a misprinted price and names the dates that stand off the
scale of the rest - both found by looking at the live desk (ops 7226, ops 7228). The page that draws them is pushed
after this run, so the engine is run ONCE by hand - a second one-off run today, disclosed to the owner - instead of
leaving the desk on yesterday's arithmetic until 14:10 UTC tomorrow.

NEVER re-run as a check (every run of this op runs the engine): ops 7224 and ops 7226 are the re-runnable ones.
No key is read; a signed code address is used and never logged.
"""
from pathlib import Path
import io
import json
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-fails-to-deliver" / "source"))
NAME = "ops_7229_fails_to_deliver_1_1_first_run"
BUCKET, FN = "justhodl-dashboard-live", "justhodl-fails-to-deliver"


def money(v):
    return "-" if v is None else ("$%sbn" % format(round(v / 1e9, 2), ",") if abs(v) >= 1e9 else "$%sM" % format(round(v / 1e6, 1), ","))


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import ftd_build as B
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=330, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:900])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7229 - the first run of the fails-to-deliver engine 1.1.0 (apply once)")
        r.section("A. what is deployed")
        info = lam.get_function(FunctionName=FN)
        with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
            z = zipfile.ZipFile(io.BytesIO(resp.read()))
        same = all(z.read(name).decode("utf-8") == (ROOT / "aws/lambdas" / FN / "source" / name).read_text(encoding="utf-8") for name in ("ftd_build.py", "lambda_function.py"))
        r.log("code of %s; state %s" % (str(info["Configuration"].get("LastModified"))[:19], info["Configuration"].get("State")))
        if not check(same and B.VERSION == "1.1.0", "the deployed code is the repository's, byte for byte (ftd_build %s)" % B.VERSION):
            r.fail("the engine was not run")
            return
        before = json.loads(s3.get_object(Bucket=BUCKET, Key="data/fails-to-deliver.json")["Body"].read())

        r.section("B. one run")
        t0 = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        out = json.loads(resp["Payload"].read() or b"{}")
        r.log("ran %.0f s; status %s; function error %s" % (time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError")))
        r.log("returned: %s" % json.dumps({k: v for k, v in out.items() if k not in ("headline", "boards")})[:900])
        if not check(out.get("ok") is True and not resp.get("FunctionError") and out.get("version") == "1.1.0", "the run completed as 1.1.0"):
            return

        r.section("C. what changed in what it published")
        desk = json.loads(s3.get_object(Bucket=BUCKET, Key="data/fails-to-deliver.json")["Body"].read())
        dates, tot, src = desk["dates"], desk["totals"], desk["source"]
        check(desk["version"] == "1.1.0" and desk["generated_at"] > before["generated_at"], "the desk is the new run's (%s, %s)" % (desk["version"], desk["generated_at"][:19]))
        r.log("prices set aside as misprints: %s: %s" % (src.get("prices_set_aside"), "; ".join("%s %s reported at %s" % (x["s"], x["date"], x["reported_price"]) for x in src.get("prices_set_aside_list") or [])))
        check(0 < src.get("prices_set_aside", 0) <= 20, "a handful of prices, not a class of them")
        changed = [(dates[i], before["totals"]["usd"][i], tot["usd"][i]) for i in range(len(dates)) if abs(before["totals"]["usd"][i] - tot["usd"][i]) > 0.5]
        r.log("dates whose dollars changed: %s" % "; ".join("%s %s -> %s" % (d, money(a), money(b)) for d, a, b in changed))
        check(all(b < a for _, a, b in changed) and len(changed) <= src.get("prices_set_aside", 0), "only the dates of those prices moved, each down")
        for m, found in sorted((tot.get("off_scale") or {}).items()):
            for x in found:
                r.log("off the scale in %s: %s at %s; the largest: %s" % (m, dates[x["at"]], money(x["value"]) if m == "usd" else format(int(x["value"]), ","),
                      "; ".join("%s %s" % (w[0], money(w[1]) if m == "usd" else format(int(w[1]), ",")) for w in x["largest"])))
        check([dates[x["at"]] for x in tot["off_scale"]["usd"]] == ["2026-06-29"], "one date stands off the scale in dollars: 2026-06-29")
        h, hb = desk["headline"], before["headline"]
        check((h["securities"], h["shares"], round(h["usd"]), h["threshold_like"], h["standing"]) == (hb["securities"], hb["shares"], round(hb["usd"]), hb["threshold_like"], hb["standing"]),
              "the latest date reads as it did: %s securities, %s, threshold-like %s, standing %s" % (format(h["securities"], ","), money(h["usd"]), h["threshold_like"], h["standing"]))
        check([x["s"] for x in desk["boards"]["largest_usd"][:20]] == [x["s"] for x in before["boards"]["largest_usd"][:20]], "the largest board is unchanged")
        r.log("history files written this run: %s of %s (only those whose content changed)" % (out.get("history_written"), out.get("history_files")))
        r.kv(hand_runs=1, prices_set_aside=src.get("prices_set_aside"), off_scale_dates=len(tot["off_scale"]["usd"]), problems=len(fails))
        if not fails:
            r.ok("1.1.0 has published: misprinted prices set aside, the off-scale date named")


if __name__ == "__main__":
    main()
