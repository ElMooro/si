"""ops 10766 (watchlist task, read only; why Burkina Faso's capacity row answers 500): for the leads with no reader yet, opens each publisher's own free data service once from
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
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402
URLS = json.loads((ROOT / "aws/ops/STAGED/ops_10766_urls.json").read_text())


def fetch(u, headers=None):
    import jh_pass
    h = {"User-Agent": "Mozilla/5.0 (JustHodl data reader)", "Accept": "*/*"}
    h.update(jh_pass.headers(u))
    h.update(headers or {})
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers=h), timeout=60) as r:
            return r.status, r.headers.get("Content-Type", ""), r.read()
    except urllib.error.HTTPError as e:
        return e.code, "", e.read()[:400]
    except Exception as e:  # noqa: BLE001
        return None, "", repr(e).encode()[:200]


def main():
    with report("ops_10766_bf_probe") as r:
        for name, spec in URLS.items():
            u, h, how = (spec, None, "head") if isinstance(spec, str) else (spec["u"], spec.get("h"), spec.get("p", "head"))
            st, ct, raw = fetch(u, h)
            txt = raw.decode("utf-8", "replace")
            if how == "ecb" and st == 200:
                rows = list(csv.DictReader(io.StringIO(txt)))
                r.log("P|%s|%s|rows=%d" % (name, st, len(rows)))
                for x in rows[:40]:
                    r.log("  E|%s|%s|%s|%s" % (x.get("KEY"), x.get("TIME_PERIOD"), x.get("OBS_VALUE"), (x.get("TITLE") or x.get("TITLE_COMPL") or "")[:90]))
            else:
                body = txt[:1800].replace("\n", " ")
                tail = txt[-900:].replace("\n", " ") if len(txt) > 2700 else ""
                r.log("P|%s|%s|%s|len=%d|%s%s" % (name, st, ct[:40], len(raw), body, (" ... TAIL " + tail) if tail else ""))
        r.ok("done")


if __name__ == "__main__":
    main()
