"""ops 10718 (watchlist task, read only): the 22 Cboe watchlist rows already in the alias map stay blank. Show each alias entry,
what the data proxy answers for the row and for its target (one call a second), and whether Cboe's two history addresses
answer from this runner."""
import json
import pathlib
import sys
import time
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"}


def http(url, timeout=60):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:300]
    except Exception as e:  # noqa: BLE001
        return None, repr(e).encode()[:200]


def series(i):
    st, raw = http(PROXY + "/series?id=" + urllib.parse.quote(i, safe=""))
    try:
        d = json.loads(raw)
        obs = d.get("obs") or []
        return {"st": st, "n": len(obs), "last": obs[-1] if obs else None, "err": str(d.get("error") or "")[:140]}
    except Exception:  # noqa: BLE001
        return {"st": st, "raw": raw[:120].decode("utf-8", "replace")}


def main():
    import boto3
    from ops_report import report
    ids = [i for i in json.loads((ROOT / "aws/ops/STAGED/ops_10716_ids.json").read_text()) if i.startswith("CBOE")]
    amap = json.loads(boto3.client("s3").get_object(Bucket="justhodl-dashboard-live", Key="data/warm/free-lanes/alias-map.json")["Body"].read())
    amap = amap.get("map") or amap
    with report("ops_10718_cboe_rows_look") as r:
        for u in ("https://cdn.cboe.com/api/global/us_indices/daily_prices/SISE_History.csv",
                  "https://cdn-api.cboe.com/api/global/delayed_quotes/charts/historical/_SISE.json",
                  "https://www.cboe.com/us/indices/dashboard/SISE/"):
            st, raw = http(u)
            r.log("runner -> %s : %s %d bytes" % (u.split("/")[2], st, len(raw or b"")))
        for i in ids:
            e = amap.get(i) or {}
            a = series(i)
            time.sleep(1)
            t = series(e["target"]) if e.get("target") else None
            time.sleep(1)
            r.log("%s alias=%s | row %s | target %s" % (i, json.dumps(e)[:160], json.dumps(a)[:200], json.dumps(t)[:200]))
        r.ok("read only")


if __name__ == "__main__":
    main()
