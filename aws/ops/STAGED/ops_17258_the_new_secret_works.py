"""ops 17258 - read-only: with the new service secret our own calls still get through: the backup-code mail engine (asked for something it does not know, so no mail
goes out), the private Sharadar desk, the symbol engine directly and through the data proxy, the site as the installed app.  Public: numbers only."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))


def main():
    import service_secret as s
    import service_secret_proof as proof
    from ops_report import report
    c = s.clients()
    with report("ops_17258_the_new_secret_works") as r:
        r.heading("ops 17258 - our own calls with the new service secret")
        new = s.value(c["ssm"])
        at = proof.addresses(c["lambda"], ["justhodl-door-relay", "justhodl-sharadar-desk", "justhodl-symdir"])
        door, service = {"X-JH-Door": proof.made(new, "key")}, {"X-JH-Service-Token": new}
        cookie = {"Cookie": proof.cookie(new), "X-JH-App": proof.APP}
        got = {
            "backup-code mail engine (400 = it knows us and refuses the made-up request)": proof.status(at["justhodl-door-relay"], {**door, "Content-Type": "application/json"}, "POST", b'{"op":"nothing"}'),
            "private Sharadar desk": proof.status(at["justhodl-sharadar-desk"].rstrip("/") + "/board", service),
            "symbol engine": proof.status(at["justhodl-symdir"].rstrip("/") + "/quote?ids=AMEX:SPY", door),
            "watchlist prices through the data proxy": proof.status(proof.DATA + "/quote?ids=AMEX:SPY", {"X-JH-Pass": proof.made(new, "pass")}),
            "watchlist prices as the installed app": proof.status(proof.SITE + "/_door/p/quote?ids=AMEX:SPY", cookie),
            "a page as the installed app": proof.status(proof.SITE + "/chart.html", {**cookie, "Accept": "text/html"}),
            "phone updates without a sign-in": proof.status(proof.SITE + "/_door/b/data/desktop/phone/latest.json", {"X-JH-App": proof.APP}),
            "another file without a sign-in (401 = refused)": proof.status(proof.SITE + "/_door/b/data/top-band.json", {"X-JH-App": proof.APP}),
        }
        for k, v in got.items():
            r.log("%s: %s" % (k, v))
        v = list(got.values())
        return 0 if v[0] == 400 and v[-1] == 401 and all(x == 200 for x in v[1:-1]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
