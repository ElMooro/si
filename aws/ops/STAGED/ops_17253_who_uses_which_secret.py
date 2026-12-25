"""ops 17253 - read-only: while the service secret is being changed (ops 17252), what each of the two opens at our Workers and stored files, who still
comes with the second one (kinds of caller, no values), and which installed apps came with a cookie.  Sealed; public: counts only."""
from collections import Counter
from pathlib import Path
import base64
import gzip
import json
import sys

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
    with report("ops_17253_who_uses_which_secret") as r:
        r.heading("ops 17253 - what each secret opens and who uses the second")
        first, second = s.value(c["ssm"]), door_bucket.second(c["ssm"])
        out["first"], out["second"], out["nothing"] = proof.sites(first), proof.sites(second) if second else None, proof.sites("")
        every = s.uses()
        out["cookies"] = sorted({" | ".join([str(w)] + what.split(" | ")[:2] + what.split(" | ")[4:]): at for at, w, what, _ in reversed(every) if what.startswith("cookie")}.items(), key=lambda x: -x[1])[:200]
        out["uses"] = [u for u in every if not u[2].startswith("cookie")][:1500]
        out["carry"] = [k.split(":")[-1][:12] for k in s.kv_keys("door:carry:")]
        out["devices"] = [k.split(":")[-1][:12] for k in s.kv_keys("door:device:")]
        opened = lambda d: sum(v == 200 for v in (d or {}).values())  # noqa: E731
        kinds = Counter(w.split(" | ")[0].split(":")[0] for _, _, w, _ in out["uses"])
        r.log("places opened by the first: %d of %d; by the second: %d; with nothing: %d; kinds counted: %s" % (opened(out["first"]), len(out["first"]), opened(out["second"]), opened(out["nothing"]), dict(kinds)))
        names, setting = s.holders(c)
        out["engines"], out["setting"] = names, sorted(setting)
        for k in s.kv_keys("door:device:"):
            d = json.loads(s.kv(k))
            out.setdefault("computers", []).append({**{x: d.get(x) for x in ("name", "at", "by", "ep", "until", "got")}, "mark": k.split(":")[-1][:12]})
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
