"""ops 10754 (watchlist task, read only; second round of ops 10753): for the leads with no reader yet, opens each publisher's own free data service once from
AWS's side (ECB keys with open positions so the right series key shows, Taiwan's statistics office tables, central bank and statistics
office APIs) and prints what answers, so a reader is written only where the value can be held against TradingView's. Nothing is written."""
import csv
import io
import json
import pathlib
import sys
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
URLS = json.loads((ROOT / "aws/ops/STAGED/ops_10754_urls.json").read_text())


def fetch(u, headers=None):
    h = {"User-Agent": "Mozilla/5.0 (JustHodl data reader)", "Accept": "*/*"}
    h.update(headers or {})
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers=h), timeout=60) as r:
            return r.status, r.headers.get("Content-Type", ""), r.read()
    except urllib.error.HTTPError as e:
        return e.code, "", e.read()[:400]
    except Exception as e:  # noqa: BLE001
        return None, "", repr(e).encode()[:200]


def main():
    with report("ops_10754_reader_probe") as r:
        for name, spec in URLS.items():
            u, h, how = (spec, None, "head") if isinstance(spec, str) else (spec["u"], spec.get("h"), spec.get("p", "head"))
            st, ct, raw = fetch(u, h)
            txt = raw.decode("utf-8", "replace")
            if how == "ecb" and st == 200:
                rows = list(csv.DictReader(io.StringIO(txt)))
                r.log("P|%s|%s|rows=%d" % (name, st, len(rows)))
                for x in rows[:40]:
                    r.log("  E|%s|%s|%s|%s" % (x.get("KEY"), x.get("TIME_PERIOD"), x.get("OBS_VALUE"), (x.get("TITLE") or x.get("TITLE_COMPL") or "")[:90]))
            elif how == "dgbas" and st == 200 and txt.startswith("{"):
                d = json.loads(txt)["data"]
                dims = d["structure"]["dimensions"]
                when = [x["name"] for x in dims["observation"][0]["values"]]
                r.log("P|%s|%s|%s" % (name, st, [[v["name"] for v in x["values"]][:6] for x in dims["series"]]))
                for k, sv in list(d["dataSets"][0]["series"].items())[:6]:
                    r.log("  D|%s|%s" % (k, [(when[int(i)], v[0]) for i, v in sv["observations"].items()][-4:]))
            elif how == "hk" and st == 200:
                d = json.loads(txt)
                ds = d.get("dataSet") or []
                r.log("P|%s|%s|n=%d|keys=%s" % (name, st, len(ds), sorted(ds[0].keys()) if ds else None))
                for x in ds[-12:]:
                    r.log("  H|%s" % json.dumps(x, ensure_ascii=False)[:300])
            elif how == "pdf" and st == 200:
                import re as _re
                r.log("P|%s|%s|%s|len=%d|links=%s" % (name, st, ct[:30], len(raw), sorted(set(_re.findall(r'href="([^"]+\.pdf)"', txt)))[:12]))
            else:
                body = txt[:1800].replace("\n", " ")
                tail = txt[-900:].replace("\n", " ") if len(txt) > 2700 else ""
                r.log("P|%s|%s|%s|len=%d|%s%s" % (name, st, ct[:40], len(raw), body, (" ... TAIL " + tail) if tail else ""))
        r.ok("done")


if __name__ == "__main__":
    main()
