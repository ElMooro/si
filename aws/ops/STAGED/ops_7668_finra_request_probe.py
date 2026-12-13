#!/usr/bin/env python3
"""ops 7668 - READ-ONLY probe: why every FINRA Query API call from justhodl-finra-full answers HTTP 400 since late August.

Khalid, 2026-12-12: every provider's data under its own provider, every series findable and on the chart. FINRA's warehouse
(data/warm/finra-full/src, 8 datasets) is stale since 2026-08-25; every refresh answers 400. This op writes nothing:

  A  the engine's state (failures, have, last runs) and which env NAMES the function carries (never values)
  B  from the runner, several request shapes against the public otcMarket datasets: GET with/without limit/offset,
     GET with the default urllib agent, POST with a JSON body (FINRA's documented form), and the 400 body text
"""
from pathlib import Path
import json
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7668_finra_request_probe"
API = "https://api.finra.org"


def req(path, method="GET", body=None, headers=None):
    h = dict(headers or {})
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        h.setdefault("Content-Type", "application/json")
    try:
        rq = urllib.request.Request(API + path, data=data, headers=h, method=method)
        with urllib.request.urlopen(rq, timeout=60) as r:
            b = r.read(400_000)
            return r.status, b, dict(r.headers)
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:600], dict(e.headers or {})
    except Exception as e:  # noqa: BLE001
        return 0, str(e).encode()[:300], {}


def main():
    import boto3
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7668 - FINRA request shapes (read-only)")
        s3 = boto3.client("s3", region_name="us-east-1")
        try:
            st = json.loads(s3.get_object(Bucket="justhodl-dashboard-live",
                                          Key="data/warm/finra-full/_state/state.json")["Body"].read())
            r.log("state keys: %s" % sorted(st)[:40])
            r.log("have: %s" % json.dumps(st.get("have"), default=str)[:1500])
            r.log("failures: %s" % json.dumps(st.get("failures"), default=str)[:2500])
            r.log("invalid: %s" % json.dumps(st.get("invalid"), default=str)[:800])
            for k in ("last_discover", "last_run", "runs", "at", "updated"):
                if k in st:
                    r.log("%s: %s" % (k, json.dumps(st[k], default=str)[:400]))
        except Exception as e:  # noqa: BLE001
            r.log("state read failed: %s" % e)
        try:
            lam = boto3.client("lambda", region_name="us-east-1")
            cfg = lam.get_function_configuration(FunctionName="justhodl-finra-full")
            env = (cfg.get("Environment") or {}).get("Variables") or {}
            r.log("env names: %s" % sorted(env))
            r.log("runtime %s memory %s timeout %s last modified %s" % (
                cfg.get("Runtime"), cfg.get("MemorySize"), cfg.get("Timeout"), cfg.get("LastModified")))
        except Exception as e:  # noqa: BLE001
            r.log("lambda config read failed: %s" % e)

        shapes = [
            ("GET accept-only limit=2", "GET", "/data/group/otcMarket/name/weeklySummary?limit=2", None,
             {"Accept": "application/json"}),
            ("GET accept-only no params", "GET", "/data/group/otcMarket/name/weeklySummary", None,
             {"Accept": "application/json"}),
            ("GET limit+offset", "GET", "/data/group/otcMarket/name/weeklySummary?limit=5&offset=0", None,
             {"Accept": "application/json"}),
            ("GET text/plain csv", "GET", "/data/group/otcMarket/name/weeklySummary?limit=2", None,
             {"Accept": "text/plain"}),
            ("GET no headers", "GET", "/data/group/otcMarket/name/weeklySummary?limit=2", None, {}),
            ("POST json limit", "POST", "/data/group/otcMarket/name/weeklySummary", {"limit": 5},
             {"Accept": "application/json"}),
            ("POST json limit offset", "POST", "/data/group/otcMarket/name/weeklySummary",
             {"limit": 5, "offset": 0}, {"Accept": "application/json"}),
            ("POST regShoDaily", "POST", "/data/group/otcMarket/name/regShoDaily", {"limit": 5},
             {"Accept": "application/json"}),
            ("GET regShoDaily", "GET", "/data/group/otcMarket/name/regShoDaily?limit=2", None,
             {"Accept": "application/json"}),
            ("POST consolidatedShortInterest", "POST", "/data/group/otcMarket/name/consolidatedShortInterest",
             {"limit": 5}, {"Accept": "application/json"}),
            ("GET consolidatedShortInterest", "GET",
             "/data/group/otcMarket/name/consolidatedShortInterest?limit=2", None, {"Accept": "application/json"}),
            ("POST treasuryWeeklyAggregates", "POST", "/data/group/fixedIncomeMarket/name/treasuryWeeklyAggregates",
             {"limit": 5}, {"Accept": "application/json"}),
            ("GET metadata otcMarket", "GET", "/metadata/group/otcMarket", None, {"Accept": "application/json"}),
            ("GET metadata weeklySummary", "GET", "/metadata/group/otcMarket/name/weeklySummary", None,
             {"Accept": "application/json"}),
            ("POST sorted desc", "POST", "/data/group/otcMarket/name/weeklySummary",
             {"limit": 3, "sortFields": ["-weekStartDate"]}, {"Accept": "application/json"}),
        ]
        for label, m, p, body, h in shapes:
            code, b, hd = req(p, m, body, h)
            txt = b.decode("utf-8", "replace").replace("\n", " ")
            r.log("%-32s -> %s  len=%d  ctype=%s  body=%s" % (label, code, len(b), hd.get("Content-Type"), txt[:260]))
        r.log("done")
    return 0


if __name__ == "__main__":
    sys.exit(main())
