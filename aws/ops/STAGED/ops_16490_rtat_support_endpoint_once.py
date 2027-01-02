"""ops 16490 (retail tracker task): ask Nasdaq Data Link ONCE at the exact endpoint its support team suggested.

Nasdaq Client Success wrote to Khalid on Dec 23 2026 (3:51 PM CT) suggesting the direct endpoint
data.nasdaq.com/api/v3/datatables/NDAQ/RTAT.json?qopts.per_page=1&api_key=<key>.  This op sends exactly that request,
once, with the key from Parameter Store, and records the UTC time, HTTP status, response headers that bear on limits,
and Nasdaq's full error text (the key is masked everywhere; the request itself is never printed with the key).

It also shows the request form the live engine sends (rtat_bank._url with the key masked) so it can be compared.

If the call answers 200: one Sharadar call (SHARADAR/TICKERS, one row) after a 3 s gap, then the retail engine
justhodl-retail-flow is started (it loads history within ndl_limit's own caps) and its public status is followed.
If it answers 429: ndl_limit's stop is recorded so no engine asks again for 6 hours; nothing else changes."""
import json
import pathlib
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
UA = "justhodl-sharadar-bank/1.0 (personal research)"   # the same User-Agent the engines send
BASE = "https://data.nasdaq.com/api/v3/datatables/"
BUCKET = "justhodl-dashboard-live"


def main():
    import boto3
    import ndl_limit as NL
    import rtat_bank as RB
    from ops_report import report
    ssm = boto3.client("ssm", region_name="us-east-1")
    s3 = boto3.client("s3")
    with report("ops_16490_rtat_support_endpoint_once") as r:
        try:
            key = ssm.get_parameter(Name="/justhodl/nasdaq-datalink/api-key", WithDecryption=True)["Parameter"]["Value"].strip()
        except Exception as ex:  # noqa: BLE001
            r.fail("key read: %s" % type(ex).__name__)
            return

        def mask(s):
            return str(s).replace(key, "<KEY>") if key else str(s)

        r.section("0. what the live engine sends")
        form = RB._url("RTAT", {"date": "2026-12-22", "qopts.per_page": 10000, "api_key": "<KEY>"})
        r.log("engine request form: GET %s" % form)
        r.log("engine User-Agent: %s; host is data.nasdaq.com directly, no redirect in between" % UA)
        try:
            r.log("ndl_limit stop left: %.1f h; lease: %s" % (NL.stopped(), json.dumps(NL._get("lease.json")[0])))
        except Exception as ex:  # noqa: BLE001
            r.log("ndl_limit state: %r" % ex)

        def ask(label, path):
            url = BASE + path + "?qopts.per_page=1&api_key=" + urllib.parse.quote(key)
            at = datetime.now(timezone.utc).isoformat(timespec="seconds")
            r.log("%s request at %s: GET %s" % (label, at, mask(url)))
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=40) as h:
                    raw = h.read()
                    hdr = {k: v for k, v in h.headers.items() if k.lower().startswith(("x-ratelimit", "retry-after", "date"))}
                    st = h.status
            except urllib.error.HTTPError as e:
                raw = e.read()
                hdr = {k: v for k, v in e.headers.items() if k.lower().startswith(("x-ratelimit", "retry-after", "date", "cf-ray"))}
                st = e.code
            except Exception as ex:  # noqa: BLE001
                r.log("%s error %s" % (label, mask(repr(ex))[:200]))
                return 0, at, ""
            body = mask(raw[:1500].decode("utf-8", "replace"))
            r.log("%s HTTP %s; headers %s" % (label, st, json.dumps(hdr)))
            if st == 200:
                try:
                    d = json.loads(raw)
                    cols = [c["name"] for c in (d.get("datatable") or {}).get("columns") or []]
                    r.log("%s answered %d row(s), columns %s" % (label, len((d.get("datatable") or {}).get("data") or []), cols))
                except Exception:  # noqa: BLE001
                    r.log("%s body (start): %s" % (label, body[:200]))
            else:
                r.log("%s full error text: %s" % (label, body))
            return st, at, body

        r.section("1. the endpoint Nasdaq support suggested, once")
        st, at, body = ask("NDAQ/RTAT", "NDAQ/RTAT.json")
        r.kv(rtat_http=st, rtat_at_utc=at)
        if st == 429:
            NL.stop429("ops", body[:160])
            r.log("recorded ndl_limit stop: no engine asks Nasdaq again for %d hours" % NL.STOP_429_H)
            r.ok("still refused: HTTP 429 at %s" % at)
            return
        if st != 200:
            r.ok("answered HTTP %s at %s (see full text above)" % (st, at))
            return

        r.section("2. Sharadar, one call")
        time.sleep(3.5)
        sst, sat, _ = ask("SHARADAR/TICKERS", "SHARADAR/TICKERS.json")
        r.kv(sharadar_http=sst, sharadar_at_utc=sat)

        r.section("3. load the retail history")
        lam = boto3.client("lambda", region_name="us-east-1")
        lam.invoke(FunctionName="justhodl-retail-flow", InvocationType="Event", Payload=json.dumps({"budget_s": 840}).encode())
        r.log("justhodl-retail-flow started (async)")
        t0 = time.time()
        last = None
        while time.time() - t0 < 900:
            time.sleep(45)
            try:
                d = json.loads(s3.get_object(Bucket=BUCKET, Key="data/retail-flow.json")["Body"].read())
            except Exception:  # noqa: BLE001
                continue
            cur = (d.get("status"), d.get("generated_at"), d.get("as_of"))
            if cur != last:
                r.log("retail-flow.json: status %s, generated %s, as_of %s" % cur)
                last = cur
            if d.get("status") != "waiting" and str(d.get("generated_at") or "") >= at:
                break
        r.kv(page_status=(last or [None])[0])
        r.ok("RTAT open (HTTP 200 at %s); Sharadar HTTP %s" % (at, sst))


if __name__ == "__main__":
    main()
