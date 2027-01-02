"""ops 10315 - prove the two new free official sources answer through the directory.

Khalid, 2026-12-17: "Fix and map everything so they cam show on my watchlist".  free_lanes 1.9 adds VSTOXX from STOXX's
own daily history file (STOXX:V2TX, standard name V2X) and the VIX futures front month built from Cboe's own
per-contract settlement files (CBOE:VX1!, standard name VX1!).  Waits for the symdir deploy, then reads each id once.
Read-only.
"""
from pathlib import Path
import json
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl personal research)"}
IDS = ["STOXX:V2TX", "V2X", "CBOE:VX1!", "VX1!", "VIX"]


def get(url, timeout=120):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as h:
            return h.status, json.loads(h.read())
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"{}")
        except Exception:  # noqa: BLE001
            return e.code, {}
    except Exception as e:  # noqa: BLE001
        return type(e).__name__, {}


def main():
    import boto3
    from ops_report import report
    with report("ops_10315_vstoxx_vix_futures_proof") as r:
        lam = boto3.client("lambda", region_name="us-east-1")
        for i in range(40):
            code = lam.get_function(FunctionName="justhodl-symdir")
            mod = code["Configuration"]["LastModified"]
            if mod >= "2026-12-18T06:40":
                r.log("symdir deployed %s" % mod)
                break
            time.sleep(30)
        else:
            r.log("symdir not redeployed yet (last %s); reading anyway" % mod)
        for sid in IDS:
            st, d = get(PROXY + "/series?" + urllib.parse.urlencode({"id": sid}))
            obs = d.get("obs") or []
            r.log("%s | %s | n=%d | %s..%s | last %s | %s | %s" % (
                sid, st, len(obs), obs[0][0] if obs else "", obs[-1][0] if obs else "", obs[-1][1] if obs else None,
                str(d.get("source") or "")[:160], str(d.get("error") or "")[:200]))
            if len(obs) > 3:
                r.log("   tail %s" % json.dumps(obs[-3:]))
            time.sleep(2)
        r.log("✅ read")


if __name__ == "__main__":
    main()
