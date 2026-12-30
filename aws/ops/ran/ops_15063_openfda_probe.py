"""Read-only probe for drug approvals: openFDA's Drugs@FDA bulk file (public domain): its size, shape, submission kinds and the
largest sponsors. Writes nothing."""
from pathlib import Path
from collections import Counter
import io
import json
import sys
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402


def get(url, n=300_000_000):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl Research"}), timeout=120) as r:
        return r.read(n)


with report("ops_15063_openfda_probe") as r:
    try:
        idx = json.loads(get("https://api.fda.gov/download.json"))
        dd = idx["results"]["drug"]["drugsfda"]
        r.log("drugsfda export %s, files %s" % (dd.get("export_date"), [(p.get("file"), p.get("size_mb")) for p in dd.get("partitions", [])]))
        r.log("other drug sets: %s" % list(idx["results"]["drug"].keys()))
        url = dd["partitions"][0]["file"]
        z = zipfile.ZipFile(io.BytesIO(get(url)))
        d = json.loads(z.read(z.namelist()[0]))
        apps = d["results"]
        r.log("applications %d, meta %s" % (len(apps), json.dumps(d.get("meta"))[:300]))
        a = next(x for x in apps if any(s.get("submission_class_code") == "TYPE 1" for s in x.get("submissions", [])))
        r.log("sample keys %s" % list(a.keys()))
        r.log("sample %s" % json.dumps({k: a[k] for k in a if k != "products"})[:2500])
        r.log("sample products %s" % json.dumps(a.get("products", [])[:2])[:1200])
        kinds, cls, status, prio = Counter(), Counter(), Counter(), Counter()
        sponsors = Counter()
        nme_years = Counter()
        for x in apps:
            sponsors[x.get("sponsor_name")] += 1
            for s in x.get("submissions", []):
                kinds[s.get("submission_type")] += 1
                cls[s.get("submission_class_code")] += 1
                status[s.get("submission_status")] += 1
                prio[s.get("review_priority")] += 1
                if s.get("submission_type") == "ORIG" and s.get("submission_status") == "AP" and s.get("submission_class_code") == "TYPE 1":
                    nme_years[str(s.get("submission_status_date", ""))[:4]] += 1
        r.log("types %s" % kinds.most_common(10))
        r.log("classes %s" % cls.most_common(25))
        r.log("status %s; priority %s" % (status.most_common(8), prio.most_common(8)))
        r.log("prefixes %s" % Counter(str(x.get("application_number", ""))[:3] for x in apps).most_common())
        r.log("new molecule approvals by year %s" % sorted(nme_years.items())[-40:])
        r.log("sponsors %s" % sponsors.most_common(60))
    except Exception as e:  # noqa: BLE001
        r.fail("openFDA: %s" % str(e)[:300])
        sys.exit(1)
    r.ok("probe done")
