"""ops 7998 (after Khalid saved his Sharadar key, Dec 15 19:58 UTC; then sync the one Lambda env copy) - ops 7996 (second look, same probe as 7994 with date filters) - ops 7994 - does the Nasdaq Data Link key the account already holds now open the Sharadar tables? (read-only)

Khalid subscribed to Sharadar (Dec 15). Sharadar is sold through Nasdaq Data Link, so the subscription is tied to
his Nasdaq Data Link account key. This reads every Parameter Store name and key-like Lambda environment value
that names nasdaq / datalink / quandl / sharadar, and asks each one value for one row of each Sharadar table.
Keys are never printed; each is shown only by where it is kept and a short fingerprint (sha256, 8 hex).
"""
from pathlib import Path
import hashlib
import json
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
REGION = "us-east-1"
WORDS = ("nasdaq", "datalink", "quandl", "sharadar")
TABLES = ["TICKERS", "SEP", "SFP", "SF1", "SF2", "SF3", "DAILY", "ACTIONS", "EVENTS", "SP500", "METRICS", "INDICATORS"]


def ask(url):
    req = urllib.request.Request(url, headers={"User-Agent": "justhodl-ops/1.0", "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=40) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8", "replace"))
    except urllib.error.HTTPError as e:
        try:
            body = json.loads(e.read().decode("utf-8", "replace"))
        except Exception:                                # noqa: BLE001
            body = {}
        return e.code, body
    except Exception as e:                               # noqa: BLE001
        return type(e).__name__, {}


QUERIES = {
    "SF1_ARQ": [{"dimension": "ARQ", "calendardate.gte": "2026-06-30"}],
    "SF1": [{}, {"ticker": "AAPL"}, {"calendardate.gte": "2026-01-01"}],
    "SEP": [{"date": "2026-12-12"}, {"date": "2026-12-14"}],
    "SFP": [{"date": "2026-12-12"}, {"date": "2026-12-14"}],
    "DAILY": [{"date": "2026-12-12"}, {"date": "2026-12-14"}],
    "METRICS": [{"date": "2026-12-14"}],
    "SF2": [{"filingdate.gte": "2026-12-01"}],
    "TICKERS": [{"table": "SF1"}],
}


def probe(key, table, extra=None):
    q = {"qopts.per_page": 3, "api_key": key}
    q.update(extra or {})
    if False:
        pass
    table = table.split("_")[0]
    url = "https://data.nasdaq.com/api/v3/datatables/SHARADAR/%s.json?%s" % (table, urllib.parse.urlencode(q))
    s, d = ask(url)
    dt = (d or {}).get("datatable") or {}
    err = (d or {}).get("quandl_error") or {}
    cols = [c.get("name") for c in dt.get("columns") or []]
    rows = dt.get("data") or []
    return {"status": s, "rows": len(rows), "columns": len(cols), "first_cols": cols[:8],
            "first_row_head": [str(x)[:12] for x in (rows[0][:5] if rows else [])],
            "error_code": err.get("code"), "error": (err.get("message") or "")[:120],
            "has_cursor": bool(((d or {}).get("meta") or {}).get("next_cursor_id"))}


def main():
    import boto3
    from ops_report import report
    ssm, lam = boto3.client("ssm", region_name=REGION), boto3.client("lambda", region_name=REGION)
    with report("ops_7998_sharadar_new_key_check") as r:
        cands = {}
        names = []
        for page in ssm.get_paginator("describe_parameters").paginate(PaginationConfig={"PageSize": 50}):
            for p in page.get("Parameters") or []:
                if any(w in p["Name"].lower() for w in WORDS):
                    names.append((p["Name"], str(p.get("LastModifiedDate"))[:19]))
        r.kv(ssm_names=names)
        for n, _ in names:
            try:
                v = ssm.get_parameter(Name=n, WithDecryption=True)["Parameter"]["Value"].strip()
            except Exception as e:                       # noqa: BLE001
                r.log("could not read %s: %s" % (n, type(e).__name__))
                continue
            if v:
                cands.setdefault(v, []).append("ssm " + n)
        for page in lam.get_paginator("list_functions").paginate():
            for f in page.get("Functions") or []:
                env = ((f.get("Environment") or {}).get("Variables")) or {}
                for k, v in env.items():
                    if any(w in k.lower() for w in WORDS) and v and v.strip():
                        cands.setdefault(v.strip(), []).append("env %s:%s" % (f["FunctionName"], k))
        r.kv(distinct_values=len(cands))
        results = {}
        for v, where in cands.items():
            fp = hashlib.sha256(v.encode()).hexdigest()[:8]
            r.section("value %s (len %d) kept at %s" % (fp, len(v), "; ".join(where[:6])))
            res = {}
            for t, qs in QUERIES.items():
                for qx in qs:
                    x = probe(v, t, qx)
                    res["%s %s" % (t, json.dumps(qx))] = x
                    r.log("%-8s %-36s HTTP %s rows %s cols %s %s %s %s" % (
                        t, json.dumps(qx), x["status"], x["rows"], x["columns"], x["first_row_head"], x["error_code"] or "", x["error"]))
            ok = [t for t, x in res.items() if x["status"] == 200 and x["rows"]]
            results[fp] = {"where": where, "open_tables": ok, "detail": res}
            r.kv(**{"open_" + fp: ok})
        # ---- sync: a Lambda environment copy that differs from Parameter Store gets the Parameter Store value
        ssm_val = None
        try:
            ssm_val = ssm.get_parameter(Name="/justhodl/nasdaq-datalink/api-key", WithDecryption=True)["Parameter"]["Value"].strip()
        except Exception as e:  # noqa: BLE001
            r.log("ssm read failed %s" % type(e).__name__)
        sfp = hashlib.sha256(ssm_val.encode()).hexdigest()[:8] if ssm_val else None
        paid = bool(sfp and sfp in results and any(k.startswith("SEP ") and v["status"] == 200 and v["rows"]
                                                   for k, v in results[sfp]["detail"].items()))
        r.kv(ssm_fingerprint=sfp, ssm_opens_current_prices=paid)
        if paid:
            for page in lam.get_paginator("list_functions").paginate():
                for f in page.get("Functions") or []:
                    env = ((f.get("Environment") or {}).get("Variables")) or {}
                    stale = [k for k, v in env.items() if any(w in k.lower() for w in WORDS) and v and v.strip() != ssm_val]
                    if stale:
                        for k in stale:
                            env[k] = ssm_val
                        lam.update_function_configuration(FunctionName=f["FunctionName"], Environment={"Variables": env})
                        r.log("env synced to Parameter Store value: %s %s" % (f["FunctionName"], stale))
        any_open = sorted({t for x in results.values() for t in x["open_tables"]})
        r.kv(sharadar_open_any=any_open)
        r.section("pack")
        r.log("PACK " + json.dumps(results)[:20000])
        r.ok("probe ran (findings above; red only if the probe itself cannot run)")


if __name__ == "__main__":
    main()
