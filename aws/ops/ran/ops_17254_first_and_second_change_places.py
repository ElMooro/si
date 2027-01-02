"""ops 17254 - Khalid, 2026-12-25: "Yes, replace the pass".  Step 2: the new service secret becomes the one in use, the old one the second; every engine that
holds it starts again (aws/ops/checks/service_secret.py).  Then: what the old one still opens at the engines' own addresses (nothing), and that our Workers and
stored files answer the new one.  Done once: a second run only looks.  Sealed; public: counts only."""
from pathlib import Path
import base64
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))


def main():
    import door_bucket
    import service_secret as s
    import service_secret_proof as proof
    from ops_report import report
    import sealed_report
    out, c = {}, s.clients()
    with report("ops_17254_first_and_second_change_places") as r:
        r.heading("ops 17254 - the new service secret is the one in use")
        out["began"] = time.strftime("%H:%M:%S", time.gmtime())
        first, second = s.value(c["ssm"]), door_bucket.second(c["ssm"])
        done = second and s.earlier(c["ssm"]) == second                     # the second is the one that was in use before
        if done:
            old, new = second, first
        else:
            old, new = first, second
            out["swap"] = s.swap(c)
        out["ended"] = time.strftime("%H:%M:%S", time.gmtime())
        ok = s.value(c["ssm"]) == new and door_bucket.second(c["ssm"]) == old
        names, setting = s.holders(c)
        wrong = [n for n in setting if c["lambda"].get_function_configuration(FunctionName=n)["Environment"]["Variables"][s.SETTING] != new]
        marked = [f["FunctionName"] for p in c["lambda"].get_paginator("list_functions").paginate() for f in p["Functions"] if f.get("Description", "").endswith(s.MARK)]
        out.update(ok=ok, setting_not_new=wrong, description_left=marked)
        out["new_at_sites"] = proof.sites(new)
        at = proof.addresses(c["lambda"], names)
        out["nothing_at_engines"] = {n: v["nothing"] for n, v in proof.engines("", at).items()}
        shut = {n: u for n, u in at.items() if out["nothing_at_engines"][n] in proof.REFUSED}
        out["old_at_engines"] = proof.engines(old, shut)
        opened = sorted(n for n, w in out["old_at_engines"].items() if any(v not in proof.REFUSED for v in w.values()))
        out["old_opens"] = opened
        good = ok and not wrong and not marked and not opened and not (out.get("swap") or {}).get("failed")
        r.log("%s to %s; engines started again: %s; failed: %d; settings not new: %d; engine addresses asked with the old one: %d, opened by it: %d; sites that answer the new one: %d of %d" % (
            out["began"], out["ended"], (out.get("swap") or {}).get("did"), len((out.get("swap") or {}).get("failed", [])), len(wrong), len(shut), len(opened), sum(v == 200 for v in out["new_at_sites"].values()), len(out["new_at_sites"])))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        return 0 if good else 1


if __name__ == "__main__":
    raise SystemExit(main())
