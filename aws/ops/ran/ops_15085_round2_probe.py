"""Read only: probe the round-two sources (Dec 30 2026): Ember monthly and yearly electricity and monthly EV sales (CC BY 4.0),
the Beige Book on the Fed Board site (1996 on, public domain) and the Minneapolis Fed archive (1970 on), and the meat rows in USDA PSD."""
from pathlib import Path
import csv
import io
import re
import sys
import urllib.request
import zipfile
from collections import Counter, defaultdict

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (JustHodl research)"}


def get(url, limit=None):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=90) as r:
        return r.status, (r.read(limit) if limit else r.read())


with report("ops_15085_round2_probe") as r:
    ok = 0
    for name, url in [("ember monthly", "https://files.ember-energy.org/public-downloads/generation/outputs/release_generation_monthly_global.csv"),
                      ("ember yearly", "https://files.ember-energy.org/public-downloads/generation/outputs/release_generation_yearly_global.csv"),
                      ("ember ev", "https://files.ember-energy.org/public-downloads/transport/outputs/monthly_ev_sales.csv"),
                      ("ember fleet", "https://files.ember-energy.org/public-downloads/transport/outputs/monthly_ev_fleet_impact.csv")]:
        try:
            st, b = get(url)
            txt = b.decode("utf-8", "replace")
            rows = list(csv.DictReader(io.StringIO(txt)))
            r.log("%s: HTTP %s, %d bytes, %d rows, columns %s" % (name, st, len(b), len(rows), list(rows[0].keys()) if rows else []))
            if rows:
                dk = next((k for k in rows[0] if k.lower() in ("date", "year", "latest available date")), None)
                if dk:
                    ds = sorted({x[dk] for x in rows})
                    r.log("  dates %s .. %s (%d)" % (ds[0], ds[-1], len(ds)))
                for k in ("Area", "Category", "Subcategory", "Variable", "Unit", "Drivetrain", "Area type"):
                    if k in rows[0]:
                        c = Counter(x[k] for x in rows)
                        r.log("  %s (%d): %s" % (k, len(c), ", ".join("%s=%d" % kv for kv in c.most_common(25))))
                if name == "ember monthly":
                    first = defaultdict(lambda: "9999")
                    for x in rows:
                        if x.get("Variable") == "Total Generation":
                            first[x["Area"]] = min(first[x["Area"]], x["Date"])
                    r.log("  first month per area (sample): %s" % ", ".join("%s %s" % kv for kv in sorted(first.items())[:40]))
                r.log("  row: %s" % rows[len(rows) // 2])
            ok += 1
        except Exception as e:  # noqa: BLE001
            r.log("%s: failed %s %s" % (name, type(e).__name__, str(e)[:200]))
    for name, url in [("fed 2025-10", "https://www.federalreserve.gov/monetarypolicy/beigebook202510.htm"),
                      ("fed 1996 list", "https://www.federalreserve.gov/monetarypolicy/beigebook1996.htm"),
                      ("fed 2010 list", "https://www.federalreserve.gov/monetarypolicy/beigebook2010.htm"),
                      ("fed archive", "https://www.federalreserve.gov/monetarypolicy/beige-book-archive.htm"),
                      ("mpls archive", "https://www.minneapolisfed.org/region-and-community/regional-economic-indicators/beige-book-archive"),
                      ("mpls 1970-05-su", "https://www.minneapolisfed.org/beige-book-reports/1970/1970-05-su"),
                      ("mpls 1985-01-ny", "https://www.minneapolisfed.org/beige-book-reports/1985/1985-01-ny"),
                      ("mpls 2025-10-su", "https://www.minneapolisfed.org/beige-book-reports/2025/2025-10-su")]:
        try:
            st, b = get(url)
            t = b.decode("utf-8", "replace")
            links = re.findall(r'href="([^"]*beige[^"]*)"', t, re.I)
            body = re.sub(r"<script.*?</script>|<style.*?</style>", " ", t, flags=re.S | re.I)
            body = re.sub(r"<[^>]+>", " ", body)
            body = re.sub(r"\s+", " ", body)
            r.log("%s: HTTP %s, %d bytes, %d beige links, words %d; links sample %s" % (name, st, len(b), len(links), len(body.split()), links[:12]))
            ok += 1
        except Exception as e:  # noqa: BLE001
            r.log("%s: failed %s %s" % (name, type(e).__name__, str(e)[:200]))
    try:
        st, b = get("https://apps.fas.usda.gov/psdonline/downloads/psd_alldata_csv.zip")
        z = zipfile.ZipFile(io.BytesIO(b))
        n = z.namelist()[0]
        rows = csv.DictReader(io.StringIO(z.read(n).decode("utf-8", "replace")))
        com = Counter()
        attr = defaultdict(Counter)
        yrs = defaultdict(set)
        for x in rows:
            c = x.get("Commodity_Description", "")
            if re.search(r"meat|poultry|dairy|cattle|swine|milk|cheese|butter|hides", c, re.I):
                com[c] += 1
                attr[c][x.get("Attribute_Description", "")] += 1
                yrs[c].add(x.get("Market_Year", ""))
        for c, k in com.most_common():
            r.log("psd %s: %d rows, years %s-%s, attributes %s" % (c, k, min(yrs[c]), max(yrs[c]), ", ".join(a for a, _ in attr[c].most_common(14))))
        ok += 1
    except Exception as e:  # noqa: BLE001
        r.log("psd failed %s %s" % (type(e).__name__, str(e)[:200]))
    r.log("sources answered: %d of 13" % ok)
    if ok < 4:
        sys.exit(1)
