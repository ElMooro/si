"""ops 10384 (watchlist mapping task, read only): which DBnomics search forms answer (ops 10383's /v22/search got 500)."""
import pathlib
import sys
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = {"User-Agent": "Mozilla/5.0 (JustHodl research; +https://justhodl.ai)", "Accept": "application/json"}
URLS = [
    "https://api.db.nomics.world/v22/providers",
    "https://api.db.nomics.world/v22/search?q=finland",
    "https://api.db.nomics.world/v22/search?q=Finland+Export+Prices",
    "https://api.db.nomics.world/v22/search?q=Finland%20Export%20Prices&limit=8",
    "https://api.db.nomics.world/v22/search?q=export+prices+finland&limit=5&offset=0",
    "https://api.db.nomics.world/v22/series?q=finland+export+prices&limit=3&observations=1",
    "https://api.db.nomics.world/v22/series/Eurostat?q=finland+export+prices&limit=3",
    "https://api.db.nomics.world/v22/series/IMF/IFS?q=finland&limit=2&observations=1",
    "https://api.db.nomics.world/v22/datasets/BCEAO?limit=5",
    "https://api.db.nomics.world/v22/providers/BCEAO",
    "https://api.db.nomics.world/v22/series/BCEAO?q=niger&limit=3",
]


def main():
    from ops_report import report
    with report("ops_10384_dbnomics_probe") as r:
        for u in URLS:
            try:
                with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=40) as h:
                    b = h.read()
                    r.log("%s -> %s %d bytes: %s" % (u[30:], h.status, len(b), b[:400].decode("utf-8", "replace").replace("\n", " ")))
            except urllib.error.HTTPError as ex:
                r.log("%s -> HTTP %s %s" % (u[30:], ex.code, ex.read()[:300]))
            except Exception as ex:  # noqa: BLE001
                r.log("%s -> %r" % (u[30:], ex))
        r.ok("probed %d forms" % len(URLS))


if __name__ == "__main__":
    main()
