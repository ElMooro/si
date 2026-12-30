"""ops 19545 - the money fund documents written once by the engine's own code from this checkout, so the page never reads a document of an
older version while the deploy lane is still queued. Changes nothing but the engine's two daily documents."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-money-fund-flows/source"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import lambda_function as L  # noqa: E402

with report("ops_19545_mmf_refresh") as r:
    r.log(json.dumps(L.lambda_handler({}, None))[:900])
    d = L.get_json(L.client(), L.DOC)
    r.kv(version=d["version"], ytd=(d["new_money"] or {}).get("all", {}).get("ytd"), interest_years=sum(1 for y in d["yearly"] if y[4] is not None), new_years=sum(1 for y in d["yearly"] if y[3] is not None))
    r.ok("written")
