#!/usr/bin/env python3
"""ops 18015 - is the EIA bank fresh, why EIA's data service said no, and does BLS's data service answer. Read-only; prints no keys."""
from pathlib import Path
import gzip
import json
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3, ssm = boto3.client("s3", region_name="us-east-1"), boto3.client("ssm", region_name="us-east-1")

    def val(n):
        try:
            return ssm.get_parameter(Name=n, WithDecryption=True)["Parameter"]["Value"]
        except Exception:  # noqa: BLE001
            return ""
    with report("ops_18015_eia_bls_probe") as r:
        def tell(name, req, keys):
            try:
                with urllib.request.urlopen(req, timeout=60) as x:
                    t = x.read().decode("utf-8", "replace")
                    code = x.status
            except urllib.error.HTTPError as e:
                t, code = e.read().decode("utf-8", "replace"), e.code
            except Exception as e:  # noqa: BLE001
                t, code = type(e).__name__, 0
            for k in keys:
                t = t.replace(k, "[key]") if k else t
            r.lines.append("%s: %s %s" % (name, code, re.sub(r"[A-Za-z0-9]{32,}", "[long]", t)[:700]))
        ua = {"User-Agent": "Mozilla/5.0 (compatible; research data reader)"}
        k = val("/justhodl/eia/api-key")
        tell("EIA", urllib.request.Request("https://api.eia.gov/v2/petroleum/pri/spt/data/?api_key=%s&frequency=daily&data[0]=value&facets[series][]=RWTC&length=3" % k, headers=ua), [k])
        b = val("/justhodl/bls-api-key") or val("/justhodl/bls/api-key")
        r.lines.append("BLS key saved: %s" % bool(b))
        body = {"seriesid": ["CUSR0000SA0", "LNS14000000"], "startyear": "2025", "endyear": "2026"}
        if b:
            body["registrationkey"] = b
        tell("BLS", urllib.request.Request("https://api.bls.gov/publicAPI/v2/timeseries/data/", data=json.dumps(body).encode(), headers=dict(ua, **{"Content-Type": "application/json"})), [b])
        for p in ("data/warm/eia-bank/petroleum/pri/spt", "data/warm/eia-bank/petroleum/pri/gnd", "data/warm/eia-bank/natural-gas/pri/fut", "data/library/eia/s/petroleum/pri/spt", "data/library/eia/s/petroleum/pri/gnd", "data/library/eia/s/natural-gas/pri/fut", "data/warm/eia-bank/_"):
            o = s3.list_objects_v2(Bucket=B, Prefix=p, MaxKeys=1000).get("Contents") or []
            r.lines.append("%s: %d objects, newest %s" % (p, len(o), sorted((x["LastModified"].strftime("%m-%d %H:%M"), x["Key"], x["Size"]) for x in o)[-4:]))
        st = json.loads(s3.get_object(Bucket=B, Key="data/warm/bls-full/_state/state.json")["Body"].read())
        r.lines.append("BLS mirror's own notes: %s" % list((st.get("failures") or {}).items())[:6])
        try:
            o = s3.list_objects_v2(Bucket=B, Prefix="data/library/eia/s/petroleum/pri/spt", MaxKeys=5)["Contents"][0]["Key"]
            d = json.loads(gzip.decompress(s3.get_object(Bucket=B, Key=o)["Body"].read()))
            r.lines.append("%s: %s" % (o, [(i, x.get("u"), len(x["o"]), x["o"][-2:]) for i, x in list(d.items())[:12]]))
        except Exception as e:  # noqa: BLE001
            r.lines.append("library: %r" % e)


if __name__ == "__main__":
    main()
