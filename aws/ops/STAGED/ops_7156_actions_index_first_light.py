"""ops 7156 - first light of justhodl-actions-index. APPLY, once:

  1. the function is the repo's, its schedule is live, Lambda's own retry is 0, the deployed schedule manifest gains it
  2. ONE run of the function, started by hand: it reads the banks' monthly files in the bucket (no provider is asked)
     and writes one document a listed ticker under data/warm/massive-standin/dividends/ and splits/ (about 26,500 small
     objects, once; later runs write only a document that changed)
  3. what it kept; the stand-in for Massive answering three engines' questions from it, beside Massive's live answer;
     a stranger asking for a document

Run again, it does not start the function a second time. Never use it as a follow-up check.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-actions-index" / "source"))
NAME = "ops_7156_actions_index_first_light"
FN = "justhodl-actions-index"


def main():
    import boto3
    import first_light_run as R
    import lambda_function as L
    import massive_standin as MS

    def after(c):
        man = c.doc_of(L.MANIFEST) or {}
        sets = man.get("sets") or {}
        c.say(json.dumps({k: v for k, v in man.items() if k != "sets"})[:600])
        for what, a in sets.items():
            c.say("  %s: %s" % (what, json.dumps(a)))
        d, s = sets.get("dividends") or {}, sets.get("splits") or {}
        c.check(man.get("version") == L.B.VERSION and man.get("listed", 0) > 12000 and not d.get("refused") and not s.get("refused"),
                "the run kept both sets for %s listings" % man.get("listed"))
        c.check(d.get("written") == d.get("tickers") == man.get("listed") and s.get("written") == s.get("tickers") == man.get("listed"),
                "a document for every listing: %s of dividends (%s with rows, %s rows), %s of splits (%s with rows, %s rows)" % (
                    d.get("written"), d.get("with_rows"), d.get("rows"), s.get("written"), s.get("with_rows"), s.get("rows")))
        c.check(d.get("frozen") is False and d.get("rows_from_fmp") == 0, "Massive feeds the bank (last written %s): every row is Massive's own" % d.get("bank_last_written"))
        state = c.doc_of(L.STATE) or {}
        c.check(len(state.get("dividends") or {}) == man.get("listed") and len(state.get("splits") or {}) == man.get("listed"), "the state holds a fingerprint a document (%d and %d)" % (
            len(state.get("dividends") or {}), len(state.get("splits") or {})))
        for key, want in ((L.SHELF + "dividends/KO.json.gz", 90), (L.SHELF + "dividends/NFLX.json.gz", 0), (L.SHELF + "splits/AAPL.json.gz", 4), (L.SHELF + "dividends/BRK.B.json.gz", 0)):
            doc = c.doc_of(key) or {}
            rows = doc.get("results")
            c.check(doc.get("complete") is True and isinstance(rows, list) and (len(rows) >= want if want else rows == []), "%s: %s rows, newest %s; %s" % (
                key[len(L.SHELF):], len(rows) if isinstance(rows, list) else None, (rows[0].get("ex_dividend_date") or rows[0].get("execution_date")) if rows else None, doc.get("sources")))
        key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]

        def massive(url):
            time.sleep(0.6)
            req = urllib.request.Request(url, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"})
            try:
                with urllib.request.urlopen(req, timeout=30) as resp:
                    return json.loads(resp.read()), None
            except urllib.error.HTTPError as e:
                return None, "HTTP %s" % e.code
            except Exception as e:                           # noqa: BLE001
                return None, type(e).__name__
        now = datetime.now(timezone.utc)
        year = (now - timedelta(days=370)).date().isoformat()
        for url, label in (("https://api.polygon.io/v3/reference/dividends?ticker=JNJ&limit=1000", "corporate-actions asking for a ticker's dividends"),
                           ("https://api.polygon.io/v3/reference/splits?ticker=TSLA&limit=1000", "corporate-actions asking for its splits"),
                           ("https://api.polygon.io/v3/reference/dividends?ticker=PG&ex_dividend_date.gte=%s&limit=20&order=desc&sort=ex_dividend_date" % year, "asset-compass asking for a year of dividends"),
                           ("https://api.polygon.io/v3/reference/dividends?ticker=MUB&ex_dividend_date.gte=%s&limit=50&order=desc" % year, "gap-metrics asking for MUB's"),
                           ("https://api.polygon.io/v3/reference/dividends?ticker=AMZN&limit=1000", "a company that pays nothing")):
            raw = MS.stand_in(url + "&apiKey=FIRSTLIGHT", now)
            ours = json.loads(raw) if raw else None
            live, err = massive(url)
            field = "execution_date" if "/splits" in url else "ex_dividend_date"
            a = sorted(str((x.get(field), x.get("cash_amount", x.get("split_to")))) for x in (ours or {}).get("results") or [])
            b = sorted(str((x.get(field), x.get("cash_amount", x.get("split_to")))) for x in (live or {}).get("results") or [])
            c.check(ours is not None and ours.get("status") == "OK" and a == b, "%s: the stand-in gives %d rows from the shelf, Massive now %d%s, the same rows: %s; %s" % (
                label, len(a), len(b), " [%s]" % err if err else "", a == b, (ours or {}).get("stand_in")))
        for path, want in ((L.SHELF + "dividends/KO.json.gz", 403), (L.STATE, 403), (L.MANIFEST, 200)):
            try:
                with urllib.request.urlopen("https://justhodl-dashboard-live.s3.amazonaws.com/" + path, timeout=20) as resp:
                    got = resp.status
            except urllib.error.HTTPError as e:
                got = e.code
            c.check(got == want, "a stranger asking the bucket for %s is answered HTTP %s (%s)" % (path[len(L.SHELF):], got, "refused" if want == 403 else "the manifest holds counts and dates only"))
        c.kv.update(listed=man.get("listed"), dividend_rows=d.get("rows"), split_rows=s.get("rows"), seconds=man.get("seconds"))
    R.light(NAME, FN, ("lambda_function.py", "ai_build.py"), "7156 - a listed ticker's dividends and splits for the stand-in: first light", L.MANIFEST, 400, None, after)


if __name__ == "__main__":
    main()
