"""ops 18601 - Khalid made a new FMP key and saved it in Parameter Store (2026-12-25 23:28 UTC: "I regenerated the new key and already saved it on aws").
(1) is it new, clean and accepted by FMP; if not, stop with nothing changed; (2) every engine that keeps the FMP key in a setting gets it there, every engine
that reads the parameter itself starts again.  No value is printed or written anywhere but where the old one stood.  Way back: put the parameter's earlier version
back and run again."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "scripts"):
    sys.path.insert(0, str(ROOT / p))
NAME, TWIN = "/justhodl/fmp/api-key", "/justhodl/fmp-api-key"
KEYED = re.compile(r"^FMP(_[A-Z]+)*_?KEY$|^FMP_TOKEN$")


def asks(key):
    """FMP's own answer to one small question: 'accepted', or what it said (never the address, which would hold the key)."""
    q = urllib.request.Request("https://financialmodelingprep.com/stable/quote?symbol=AAPL", headers={"apikey": key, "User-Agent": "justhodl-ops"})
    try:
        with urllib.request.urlopen(q, timeout=30) as f:
            d = json.loads(f.read())
        return "accepted" if isinstance(d, list) and d and d[0].get("price") else "answered without a price"
    except urllib.error.HTTPError as e:
        return "HTTP %d" % e.code
    except Exception as e:  # noqa: BLE001
        return type(e).__name__


def give(lam, ready, name, new, olds):
    """The engine's settings stay as they are, but for the FMP key."""
    for attempt in range(5):
        try:
            f = ready(lam, name)
            env = dict(f["Environment"]["Variables"])
            mine = [k for k, v in env.items() if KEYED.match(k) or v.strip() in olds]
            stale = [k for k in mine if env[k] != new]
            if not stale:
                return "had it", mine, []
            other = [k for k in stale if env[k].strip() not in olds]
            env.update({k: new for k in stale})
            lam.update_function_configuration(FunctionName=name, Environment={"Variables": env}, RevisionId=f["RevisionId"])
            g = ready(lam, name)["Environment"]["Variables"]
            return ("done" if g == env else "FAILED read back"), mine, other
        except Exception as e:  # noqa: BLE001
            if attempt == 4:
                return "FAILED " + type(e).__name__, [], []
            time.sleep(3 + 3 * attempt)


def main():
    from ops_report import report
    import sealed_report
    import service_secret as ss
    from shared_dependents import dependents
    out = {}
    with report("ops_18601_fmp_key_in_place") as r:
        r.heading("ops 18601 - the new FMP key")
        c = ss.clients()
        ssm, lam = c["ssm"], c["lambda"]
        now = ssm.get_parameter(Name=NAME, WithDecryption=True)["Parameter"]
        raw, new = now["Value"], now["Value"].strip()
        hist = sorted(((h["Version"], h["Value"].strip()) for p in ssm.get_paginator("get_parameter_history").paginate(Name=NAME, WithDecryption=True) for h in p["Parameters"]), reverse=True)
        olds = {v for _, v in hist if v and v != new and len(v) > 15}
        age = (datetime.now(timezone.utc) - now["LastModifiedDate"]).total_seconds() / 60
        said = "accepted"
        for _ in range(3):
            said = asks(new)
            if said == "accepted":
                break
            time.sleep(5)
        out["parameter"] = {"version": now["Version"], "type": now["Type"], "minutes old": round(age, 1), "blank around it": raw != new, "plain": bool(re.fullmatch(r"[A-Za-z0-9]{20,64}", new)),
                            "differs from the one before": len(hist) < 2 or hist[1][1] != new, "FMP": said}
        r.log("parameter: %s" % json.dumps(out["parameter"]))
        bad = said != "accepted" or not out["parameter"]["differs from the one before"] or now["Type"] != "SecureString"
        if not bad:
            if raw != new:
                ss.keep(ssm, NAME, new)
                r.log("a blank around the key was taken off in the store")
            try:
                twin = ssm.get_parameter(Name=TWIN, WithDecryption=True)["Parameter"]["Value"].strip()
                if twin != new:
                    ssm.put_parameter(Name=TWIN, Value=new, Type="SecureString", Overwrite=True)
                out["twin"] = "had it" if twin == new else "done"
            except ssm.exceptions.ParameterNotFound:
                out["twin"] = "there is none"
            live, hold, hidden = set(), [], []
            for page in lam.get_paginator("list_functions").paginate():
                for f in page["Functions"]:
                    live.add(f["FunctionName"])
                    e = f.get("Environment") or {}
                    if e.get("Error"):
                        hidden.append(f["FunctionName"])
                    if any(KEYED.match(k) or v.strip() in olds for k, v in (e.get("Variables") or {}).items()):
                        hold.append(f["FunctionName"])
            with ThreadPoolExecutor(8) as ex:
                did = dict(zip(hold, ex.map(lambda n: give(lam, ss.ready, n, new, olds), hold)))
            out["settings"] = {"engines": len(hold), "did": {k: sum(v[0] == k for v in did.values()) for k in sorted({v[0] for v in did.values()})},
                               "failed": sorted(n for n, v in did.items() if v[0].startswith("FAILED")), "names": {n: v[1] for n, v in did.items()},
                               "held another FMP key": sorted(n for n, v in did.items() if v[2]), "settings not readable": hidden}
            r.log("in a setting: %d engines, %s; held a different older key: %d; failed: %d" % (len(hold), out["settings"]["did"], len(out["settings"]["held another FMP key"]), len(out["settings"]["failed"])))
            # Engines that read the parameter by themselves and may still have the old one in memory.
            read = set(dependents(ROOT, ["aws/shared/fmp_analyst.py", "aws/shared/equity_enrich.py"]))
            for p in (ROOT / "aws/lambdas").glob("*/source/**/*.py"):
                if "/justhodl/fmp" in p.read_text(errors="replace"):
                    read.add(p.relative_to(ROOT / "aws/lambdas").parts[0])
            read = sorted((read & live) - set(hold))
            with ThreadPoolExecutor(8) as ex:
                again = dict(zip(read, ex.map(lambda n: ss.start_again(lam, n), read)))
            out["read it themselves"] = again
            r.log("read it themselves: %d engines started again, %d failed" % (len(read), sum(v.startswith("FAILED") for v in again.values())))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
