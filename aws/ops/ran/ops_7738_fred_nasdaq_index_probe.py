"""ops 7738 - do FRED's free Nasdaq daily index series cover the blank NASDAQ: watchlist ids?

Khalid 2026-12-15 asked whether Nasdaq's paid data sets would help.  ops 7735 left ~1,176 NASDAQ: ids blank,
mostly Nasdaq index codes.  FRED release 328 "Nasdaq Daily Index Data" is free and already keyed in the
system.  Read only: list every series of release 328 and match NASDAQ<code> against the blank ids
(aws/ops/STAGED/ops_7731_blank_ids.json, minus the ones ops 7736 banked).  Writes nothing.  Key never printed.
"""
from pathlib import Path
import json
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))


def main():
    from ops_report import report
    from managed_secret import managed_secret
    with report("ops_7738_fred_nasdaq_index_probe") as r:
        try:
            key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
            ids = json.loads((ROOT / "aws/ops/STAGED/ops_7731_blank_ids.json").read_text())
            ids = ids if isinstance(ids, list) else ids.get("ids", [])
            blank = sorted({i.split(":", 1)[1] for i in ids if str(i).startswith("NASDAQ:")})
            series, off = {}, 0
            while True:
                q = urllib.parse.urlencode({"release_id": 328, "api_key": key, "file_type": "json",
                                            "limit": 1000, "offset": off})
                with urllib.request.urlopen("https://api.stlouisfed.org/fred/release/series?" + q, timeout=60) as h:
                    d = json.loads(h.read())
                for s in d.get("seriess", []):
                    series[s["id"]] = (s.get("observation_end"), s.get("observation_start"), s.get("title", "")[:70])
                off += 1000
                if off >= int(d.get("count", 0)):
                    break
                time.sleep(0.6)
            r.kv(release_328_series=len(series), blank_nasdaq_ids=len(blank))
            hit, fresh = [], []
            for c in blank:
                for sid in ("NASDAQ" + c, "NASDAQ" + c.replace(".", "")):
                    if sid in series:
                        hit.append((c, sid) + series[sid])
                        if (series[sid][0] or "") >= "2026-11-01":
                            fresh.append(c)
                        break
            r.kv(matched=len(hit), matched_current=len(fresh))
            ends = {}
            for h in hit:
                ends[(h[2] or "")[:7]] = ends.get((h[2] or "")[:7], 0) + 1
            r.log("matched by last month: " + json.dumps(dict(sorted(ends.items())[-8:])))
            for h in hit[:40]:
                r.log(f"{h[0]} -> {h[1]} {h[3]}..{h[2]} {h[4]}")
            miss = [c for c in blank if c not in {h[0] for h in hit}]
            r.log("unmatched sample: " + ", ".join(miss[:80]))
            r.ok("read only")
        except Exception as e:  # noqa: BLE001
            r.fail(f"{type(e).__name__}: {e}")
            sys.exit(1)
    sys.exit(0)


if __name__ == "__main__":
    main()
