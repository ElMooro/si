"""ops 17232 - READ-ONLY, after 17231: the site's own tally of caller kinds (network, program, first part of the path; no address, no query) for 09:00 to 15:00 UTC on
2026-12-25, to name what kept the symbol engine busy. The tally is the sign-in lock's, which only watches. Sealed."""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import base64
import gzip
import json
import os
import sys
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
KV = "https://api.cloudflare.com/client/v4/accounts/%s/storage/kv/namespaces/43a046649f05407dac2b9e50a489e2e9" % os.environ.get("CLOUDFLARE_ACCOUNT_ID", "")


def cf(path):
    with urllib.request.urlopen(urllib.request.Request(KV + path, headers={"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"]}), timeout=30) as f:
        return f.read()


def main():
    from ops_report import report
    import sealed_report
    with report("ops_17232_symdir_caller_kinds") as r:
        r.heading("ops 17232 - caller kinds while the symbol engine was busy (read only)")
        keys, cursor = [], ""
        while True:
            d = json.loads(cf("/keys?prefix=door:seen:&limit=1000" + ("&cursor=" + cursor if cursor else "")))
            keys += [k["name"] for k in d["result"]]
            cursor = (d.get("result_info") or {}).get("cursor") or ""
            if not cursor:
                break
        now = [k for k in keys if any("2026-12-25T%02d" % h in k for h in range(8, 16))]
        who, hours = Counter(), defaultdict(Counter)
        with ThreadPoolExecutor(16) as ex:
            for k, raw in zip(now, ex.map(lambda k: cf("/values/" + urllib.parse.quote(k, safe="")), now)):
                w, at = k.split(":")[2], k.split("2026-12-25T")[1][:4] + "0"
                for kind, c in json.loads(raw).items():
                    a = kind.split(" | ")
                    who[w + " | " + kind] += c
                    hours[at][" | ".join([w] + a[:3])] += c
        OUT = {"keys": len(keys), "read": len(now), "who": who.most_common(500), "hours": {h: c.most_common(8) for h, c in sorted(hours.items())}}
        r.log("tallies read: %d" % len(now))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read only")


if __name__ == "__main__":
    raise SystemExit(main())
