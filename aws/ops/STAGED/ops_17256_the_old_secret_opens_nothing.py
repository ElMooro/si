"""ops 17256 - Khalid, 2026-12-25: "Yes, replace the pass".  The proof: every value made from the old service secret is refused at the site, both proxies, the
stored files, every engine address, every gateway and push channel, exactly like somebody who brings nothing; the new one still opens what it should.
Read-only.  Sealed; public: counts only."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import base64
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))


def main():
    import boto3
    from botocore.config import Config
    import door_bucket
    import service_secret as s
    import service_secret_proof as proof
    from ops_report import report
    import sealed_report
    out, c = {}, s.clients()
    with report("ops_17256_the_old_secret_opens_nothing") as r:
        r.heading("ops 17256 - the old service secret opens nothing")
        old, new = s.earlier(c["ssm"]), s.value(c["ssm"])
        assert old and old != new and not door_bucket.second(c["ssm"]), "the old one is not out yet"
        out["old"], out["new"], out["nothing"] = proof.sites(old), proof.sites(new), proof.sites("")
        out["old_own_sign_in"] = proof.own_sign_in(old)
        names = [f["FunctionName"] for p in c["lambda"].get_paginator("list_functions").paginate() for f in p["Functions"]]
        at = proof.addresses(c["lambda"], names)
        stranger = {n: v["nothing"] for n, v in proof.engines("", at).items()}
        out["stranger_at_engines"] = stranger
        out["old_at_engines"] = proof.engines(old, {n: u for n, u in at.items() if stranger[n] in proof.REFUSED})
        gates, sockets = proof.gateways([boto3.client(n, region_name=s.REGION, config=Config(retries={"max_attempts": 12, "mode": "adaptive"})) for n in ("apigatewayv2", "apigateway")])
        with ThreadPoolExecutor(8) as ex:
            asks = [(u, w, h) for u in gates for w, h in proof.ways(old)]
            out["old_at_gateways"] = [[u, w, st] for (u, w, _), st in zip(asks, ex.map(lambda a: proof.status(a[0], a[2]), asks))]
        out["old_at_channels"] = [[h, w, proof.channel(h, p, x)] for h, p in sockets for w, x in proof.ways(old)]
        out["new_at_channels"] = [[h, proof.channel(h, p, {"X-JH-Door": proof.made(new, "key"), "Origin": proof.SITE})] for h, p in sockets]
        opened = ["site: " + k for k, v in out["old"].items() if v not in proof.REFUSED] + ["engine: " + n for n, w in out["old_at_engines"].items() if any(v not in proof.REFUSED for v in w.values())]
        opened += ["gateway: " + u for u, _, v in out["old_at_gateways"] if v not in proof.REFUSED] + ["channel: " + h for h, _, v in out["old_at_channels"] if v == 101] + ([] if out["old_own_sign_in"] in proof.REFUSED else ["own sign-in"])
        out["opened"] = opened
        works = sum(v == 200 for v in out["new"].values())
        r.log("asked with the old one: %d ways at the site, proxies and stored files, %d engine addresses, %d gateway ways, %d push channel ways; it opens: %d; the new one is answered at %d of %d; engine addresses that did not refuse a stranger just now: %d" % (
            len(out["old"]), len(out["old_at_engines"]), len(out["old_at_gateways"]), len(out["old_at_channels"]), len(opened), works, len(out["new"]), len(at) - len(out["old_at_engines"])))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        return 0 if not opened and works >= 13 else 1


if __name__ == "__main__":
    raise SystemExit(main())
