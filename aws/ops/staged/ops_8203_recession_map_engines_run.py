"""ops 8203 - run the recession map's chain once after the 61-country release, then read what it published:
justhodl-cycle-features -> justhodl-global-business-cycle -> justhodl-global-recession. Each engine is run the way
its daily schedule runs it (no special payload). Reads data/cycle/features-manifest.json, data/global-business-cycle.json
and data/global-recession.json back and reports every new economy's reading, basis, pillars and one-year change."""
import gzip
import json
import sys
import time
from pathlib import Path

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_8203_recession_map_engines_run"
BUCKET = "justhodl-dashboard-live"
NEW = ("PER MAR CHL FIN COL CRI ARG SAU THA MYS PHL VNM EGY HKG SGP TWN ARE QAT KWT EST LVA LTU SVK SVN LUX ISL "
       "BGR HRV ROU").split()


def read(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def main():
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1",
                       config=Config(read_timeout=920, connect_timeout=30, retries={"max_attempts": 0}))
    with report(NAME) as r:
        r.heading("Recession map: run the chain with 61 economies")
        for fn in ("justhodl-cycle-features", "justhodl-global-business-cycle", "justhodl-global-recession"):
            cfg = lam.get_function_configuration(FunctionName=fn)
            r.log("%s deployed %s (%s)" % (fn, cfg.get("LastModified"), (cfg.get("Description") or "")[:80]))
            t0 = time.time()
            resp = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=b"{}")
            body = resp["Payload"].read().decode("utf-8", "replace")
            r.log("  invoke -> %s %s in %.0fs: %s" % (resp.get("StatusCode"), resp.get("FunctionError") or "ok",
                                                      time.time() - t0, body[:600]))
            if resp.get("FunctionError"):
                raise RuntimeError(fn + " failed")
        man = read(s3, "data/cycle/features-manifest.json")
        r.log("features %s generated %s countries %s" % (man.get("version"), man.get("generated_at"), man.get("n_countries")))
        for k in ("bcrp_peru", "imf_trade", "fleet_unemployment", "oecd_kei", "lane_BCRP_PE", "lane_IMF_IMTS"):
            if k in (man.get("sources") or {}):
                r.log("  source %s: %s" % (k, json.dumps(man["sources"][k])[:400]))
        cov = man.get("coverage") or {}
        gbc = read(s3, "data/global-business-cycle.json")
        bc = gbc.get("by_country") or {}
        r.log("gbc %s countries_total %s global_phase %s avg_cli %s" % (
            gbc.get("engine_version"), gbc.get("countries_total"),
            (gbc.get("aggregate") or {}).get("global_phase"), (gbc.get("aggregate") or {}).get("global_avg_cli")))
        rows = []
        for iso in NEW:
            row, c = bc.get(iso) or {}, cov.get(iso) or {}
            comp = row.get("composite") or {}
            rows.append([iso, row.get("phase"), row.get("cli_level"), row.get("trend"), row.get("phase_basis"),
                         ",".join(sorted((comp.get("pillars") or {}).keys())), comp.get("as_of"),
                         row.get("cli_change_12m"), row.get("source"), c.get("fresh_features"),
                         json.dumps(c.get("features"))[:220]])
        r.log("iso | phase | cli | trend | basis | pillars | as_of | chg_12m | equity source | fresh feats | features")
        for x in rows:
            r.log("  " + " | ".join(str(v) for v in x))
        n12 = sum(1 for v in bc.values() if isinstance(v, dict) and v.get("cli_change_12m") is not None)
        r.log("rows with a one-year change: %d of %d" % (n12, len(bc)))
        rec = read(s3, "data/global-recession.json")
        r.log("recession %s generated %s scored %s excluded %s" % (
            rec.get("engine_version") or rec.get("version"), rec.get("generated_at"),
            (rec.get("coverage") or {}).get("n_countries_scored"), (rec.get("coverage") or {}).get("n_excluded")))
        ex = rec.get("excluded") or []
        r.log("  excluded: " + ", ".join("%s (%s)" % (e.get("iso3"), str(e.get("reason") or "")[:60]) for e in ex if isinstance(e, dict)))
        mine = {x.get("iso3"): x for x in rec.get("countries") or [] if isinstance(x, dict)}
        for iso in ("USA", "PER", "MAR", "CHL", "FIN"):
            x = mine.get(iso) or {}
            r.log("  %s: %s" % (iso, json.dumps({k: x.get(k) for k in ("phase", "cli", "cli_level", "trend", "cli_change_12m",
                                                                    "phase_basis", "gdp_weight")})))


if __name__ == "__main__":
    main()
