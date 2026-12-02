"""ops 7162 - first light of justhodl-reference-shelf. APPLY, once:

  1. the function is the repo's, its schedule is live, Lambda's own retry is 0, the deployed schedule manifest gains it
  2. ONE run of the function, started by hand: it reads the bucket only (Massive's last list and details documents,
     Nasdaq Trader's directory, companies' filings, the funds' ledger, the banks' split months - no provider is asked)
     and writes the list of listings and one details document a ticker under data/warm/massive-standin/ (about 13,300
     small objects, once; later runs write only a document that changed, or one getting old)
  3. what it kept: every document's field names (no identifier), the stand-in for Massive answering from the shelf
     beside Massive's live answer, and a stranger asking for a document

Run again, it does not start the function a second time. Never use it as a follow-up check.
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-reference-shelf" / "source"))
NAME = "ops_7162_reference_shelf_first_light"
FN = "justhodl-reference-shelf"
SHOW = ["AAPL", "MSFT", "BRK.B", "GOOGL", "JPM", "SPY", "QQQ", "TLT"]


def names(x):
    """Every field NAME at any depth (values are not looked at: a ticker is called CIK)."""
    if isinstance(x, dict):
        for k, v in x.items():
            yield k
            yield from names(v)
    elif isinstance(x, list):
        for v in x:
            yield from names(v)


def main():
    import boto3
    import first_light_run as R
    import lambda_function as L
    import massive_standin as MS
    B = L.B

    def after(c):
        man = c.doc_of(L.MANIFEST) or {}
        lst, det = man.get("list") or {}, man.get("details") or {}
        c.say("the list: %s" % json.dumps({k: v for k, v in lst.items() if k not in ("new_e_g", "gone_e_g")}))
        c.say("details: %s" % json.dumps(det)[:1500])
        c.check(man.get("version") == B.VERSION and man.get("not_written") == [] and lst.get("written") is True and lst.get("from") == "massive" and lst.get("rows", 0) > 13000,
                "the run kept the list: %s rows, Massive's own (the bank's list was written %s)" % (lst.get("rows"), lst.get("massive_list_written")))
        c.check(det.get("written") == det.get("tickers") == lst.get("rows") and det.get("massive_documents_read", 0) >= 0.99 * det.get("tickers", 1),
                "a details document for every listing: %s written; Massive's own document read for %s" % (det.get("written"), det.get("massive_documents_read")))
        state = c.doc_of(L.STATE) or {}
        c.check(state.get("through") == datetime.now(timezone.utc).date().isoformat() and len(state.get("prints") or {}) == det.get("tickers"),
                "the state: brought through %s, a fingerprint a document (%d), share counts of %d tickers, %d filed counts" % (
                    state.get("through"), len(state.get("prints") or {}), len(state.get("shares") or {}), len(state.get("sec") or {})))
        kept = c.doc_of(L.SHELF + L.LIST) or {}
        rows = kept.get("results") or []
        theirs = B.rows_of(c.doc_of(L.BANK + L.LIST))
        c.check(len(rows) == lst.get("rows") and rows == [B.plain(r) for r in sorted(theirs, key=lambda r: r["ticker"]) if r.get("active", True)],
                "the list on the shelf is Massive's %d rows without the identifiers; a row's fields: %s" % (len(theirs), sorted(rows[0]) if rows else None))
        keys, token = [], None
        while True:
            kw = {"Bucket": R.LIVE, "Prefix": L.SHELF + "ticker-details/", "MaxKeys": 1000}
            if token:
                kw["ContinuationToken"] = token
            page = c.s3.list_objects_v2(**kw)
            keys += [o["Key"] for o in page.get("Contents", [])]
            token = page.get("NextContinuationToken")
            if not token:
                break
        with ThreadPoolExecutor(32) as pool:
            docs = list(pool.map(c.doc_of, keys))
        fields = Counter(k for d in docs if d for k in names(d))
        bad = sorted(k for k in fields if k.lower() in B.IDENTIFIERS or any(w in k.lower() for w in ("figi", "cusip", "isin", "sedol")))
        named = sum(1 for key, d in zip(keys, docs) if d and (d.get("results") or {}).get("ticker") == key.rsplit("/", 1)[1][:-8])
        c.check(len(keys) == det.get("tickers") and named == len(keys) and not bad, "%d details documents on the shelf, each its own ticker's (%d); identifier fields in them: %s" % (len(keys), named, bad or "none"))
        c.say("   every field name in them: %s" % sorted(fields))
        sources = Counter(((d or {}).get("kept") or {}).get("shares", {}).get("source") for d in docs)
        c.say("   where a document's share counts are from: %s" % dict(sources))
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
        for t in SHOW:
            raw = MS.stand_in("https://api.polygon.io/v3/reference/tickers/%s?apiKey=FIRSTLIGHT" % t, now)
            ours = (json.loads(raw) if raw else {}) or {}
            live, err = massive("https://api.polygon.io/v3/reference/tickers/%s" % t)
            a, b = ours.get("results") or {}, (live or {}).get("results") or {}
            same = [k for k in ("name", "type", "primary_exchange", "list_date", "sic_description", "total_employees") if a.get(k) == b.get(k)]

            def off(k):
                return "%.2f%% apart" % (abs(a[k] / b[k] - 1) * 100) if a.get(k) and b.get(k) else ("neither has one" if not a.get(k) and not b.get(k) else "ours %s, Massive %s" % (a.get(k), b.get(k)))
            near = all(abs(a[k] / b[k] - 1) <= 0.03 for k in ("weighted_shares_outstanding", "share_class_shares_outstanding") if a.get(k) and b.get(k))
            c.check(bool(a) and (ours.get("stand_in") or {}).get("source") == "shelf ticker-details" and (err or (len(same) == 6 and near)),
                    "%s from the shelf%s: six plain fields equal Massive's live answer on %d; weighted shares %s, one class %s, market cap %s" % (
                        t, " (Massive: %s)" % err if err else "", len(same), off("weighted_shares_outstanding"), off("share_class_shares_outstanding"), off("market_cap")))
        url = "https://api.polygon.io/v3/reference/tickers?market=stocks&type=ADRC&active=true&limit=1000"
        ours = json.loads(MS.stand_in(url + "&apiKey=FIRSTLIGHT", now) or b"{}")
        live, err = massive(url)
        a, b = [x["ticker"] for x in ours.get("results") or []], [x["ticker"] for x in (live or {}).get("results") or []]
        c.check(a and (ours.get("stand_in") or {}).get("source") == "shelf tickers-stocks-active/latest" and (err or a == b),
                "the list of depositary receipts from the shelf: %d tickers; Massive live %d%s; the same in the same order: %s" % (len(a), len(b), " [%s]" % err if err else "", a == b))
        for path in (L.SHELF + L.LIST, L.SHELF + "ticker-details/AAPL.json.gz", L.STATE, L.MANIFEST):
            try:
                with urllib.request.urlopen("https://justhodl-dashboard-live.s3.amazonaws.com/" + path, timeout=20) as resp:
                    got = resp.status
            except urllib.error.HTTPError as e:
                got = e.code
            except Exception as e:                           # noqa: BLE001
                got = type(e).__name__
            c.check(got == 403, "a stranger asking the bucket for %s is refused (HTTP %s)" % (path[len(L.SHELF):], got))
        c.kv.update(listed=lst.get("rows"), documents=det.get("written"), seconds=man.get("seconds"), counts=json.dumps(det.get("counts")))
    R.light(NAME, FN, ("lambda_function.py", "rs_build.py"), "7162 - the list of listings and every ticker's details for the stand-in: first light", L.MANIFEST, 700, None, after)


if __name__ == "__main__":
    main()
