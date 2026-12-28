"""ops 10747 (watchlist task, read only): for the countries whose GDP growth row shows the World Bank's yearly figure, every series
in the national-stats banks whose name speaks of GDP / gross domestic product, with its last readings, so a quarterly official series
can be held against TradingView's value. Nothing is written."""
import gzip
import json
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
B = "justhodl-dashboard-live"
CC = set("AF AM AZ BB BD BH BI BJ BN BO BS BT BW BZ CI CM CV DJ DZ EC EG ET FJ GA GH GM GN GY HT IL IQ IR JM KE KG KH KM KW KZ LA LB LR LS LU LY MD ME MG MK ML MO MR MU MV MW MY MZ NA NE NG NP OM PA PK QA RW SC SG SN SO SR TD TG TH TJ TL TN TZ UA UG UZ VE VN XK ZM".split())


def doc(s3, k):
    b = s3.get_object(Bucket=B, Key=k)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def main():
    import boto3
    s3 = boto3.client("s3")
    with report("ops_10747_gdp_candidates") as r:
        st = doc(s3, "data/national-stats.json")
        pubs = st.get("publishers") or []
        r.log("publishers %d; sample keys %s" % (len(pubs), sorted(pubs[0].keys())[:20] if pubs else None))
        for p in pubs:
            slug = p.get("slug")
            try:
                bank = doc(s3, "data/warm/natstats/%s/series.json.gz" % slug)
            except Exception:  # noqa: BLE001
                continue
            for s in bank.get("series") or []:
                nm = str(s.get("name") or "")
                if not re.search(r"\bGDP\b|gross domestic product|B1GQ|PIB\b|produit int|producto interno", nm + " " + str(s.get("id")), re.I):
                    continue
                m = re.match(r"^([A-Z]{3})\.", str(s.get("id")))
                ctry = str(p.get("country") or "")
                obs = s.get("obs") or []
                if not obs or obs[-1][0] < "2025-06":
                    continue
                r.log("SER|%s|%s|%s|%s|%s|%s|n=%d|%s" % (slug, ctry, s["id"], nm[:90], s.get("freq"), s.get("unit"), len(obs), obs[-5:]))
        r.ok("done")


if __name__ == "__main__":
    main()
