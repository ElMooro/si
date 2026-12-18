"""ops 10304 - read every standard name through the directory (/series) and list the ones that answer an error or stale bars.

Khalid, 2026-12-17/18: "map everything so they can show on my watchlist" and "i should be able to add there every single
metric in my system data".  The My heat map work found 177 of the 716 standard names answered errors; this run lists every
failing or stale name with the error and the ids it tried, so each gets a working source.  Read-only; paced at about
one call every 1.3 s (well under the directory's hourly budget).
"""
from pathlib import Path
import json
import sys
import time
import urllib.parse
import urllib.request
from collections import Counter
from datetime import date

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl personal research)"}
FRESH = {"index": 4, "yield": 5, "fx": 4, "future": 4, "crypto": 3, "commodity": 5, "credit": 6, "rate": 400, "equity": 5}


def get(url, timeout=90):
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
    from ops_report import report
    doc = json.loads((ROOT / "aws/lambdas/justhodl-symdir/source/std-names.json").read_text())
    with report("ops_10304_std_names_every_series") as r:
        bad, stale, ok, spliced, short = [], [], 0, [], []
        kinds = Counter()
        t0, done = time.time(), 0
        for i, e in enumerate(doc["entries"]):
            if time.time() - t0 > 50 * 60:
                r.log("time guard: stopped after %d of %d names" % (done, len(doc["entries"])))
                break
            done += 1
            name, kind, ids, cid = e[0], e[1], e[2], e[3]
            st, d = get(PROXY + "/series?" + urllib.parse.urlencode({"id": cid}))
            time.sleep(1.0)
            obs = d.get("obs") or []
            last = str(obs[-1][0])[:10] if obs else ""
            if st != 200 or not obs:
                bad.append((cid, name, kind, st, str(d.get("error") or "")[:220], ids[:4]))
                kinds["bad:" + kind] += 1
                continue
            try:
                days = (date.today() - date.fromisoformat(last)).days
            except Exception:  # noqa: BLE001
                days = 9999
            if days > FRESH.get(kind, 5):
                stale.append((cid, name, kind, last, str(d.get("via") or d.get("source") or "")[:120], ids[:4]))
                kinds["stale:" + kind] += 1
            else:
                ok += 1
            if "earlier history" in str(d.get("source") or ""):
                spliced.append(cid)
            elif len(obs) < 60 and kind != "rate":
                short.append("%s (%d)" % (cid, len(obs)))
        r.kv(names=len(doc["entries"]), read=done, ok=ok, errors=len(bad), stale=len(stale))
        r.log("by kind: " + json.dumps(dict(sorted(kinds.items()))))
        r.log("history borrowed from an older source (%d): %s" % (len(spliced), ", ".join(spliced[:120])))
        r.log("fewer than 60 points (%d): %s" % (len(short), ", ".join(short[:120])))
        r.log("## errors")
        for b in bad:
            r.log("ERR %s | %s | %s | %s | %s | ids %s" % b)
        r.log("## stale")
        for s in stale:
            r.log("OLD %s | %s | %s | last %s | %s | ids %s" % s)


if __name__ == "__main__":
    main()
