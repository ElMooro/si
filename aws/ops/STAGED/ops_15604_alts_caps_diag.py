#!/usr/bin/env python3
"""ops 15604 - read-only: which market values disagree in the altcoin bank (Khalid, 2026-12-22, altvsbtc.com parity). Days whose ten largest coins
add up to more than the whole market, and Coin Metrics' two market-value records beside CoinMarketCap's for the largest coins."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-alts-vs-btc/source"):
    sys.path.insert(0, str(ROOT / p))
NAME = "ops_15604_alts_caps_diag"


def main():
    from ops_report import report
    import lambda_function as L
    with report(NAME) as r:
        snaps, names, latest, newest = L.listings({"backfill": 0, "dry": True}, [], 0)
        seen = {}
        for d in sorted(snaps):
            b = next((x for x in snaps[d] if x[0] == 1), None)
            for x in snaps[d][:12]:
                if b and x[0] != 1 and x[2] > .4 * b[2]:
                    seen.setdefault((x[0], names.get(str(x[0]), ["?"])[0]), []).append((d, x[2], x[1]))
            if not b:
                r.log("no bitcoin on %s" % d)
        for k, v in seen.items():
            r.log("%s: %d days %s .. %s" % (k, len(v), v[0], v[-1]))
        day0 = min(snaps)
        S = {x[0]: x for x in snaps[day0]}
        for x in snaps[newest][:75]:
            s = names[str(x[0])][0].lower()
            m = (L.jget(L.CM + s + ".json.gz") or {}).get("m") or {}
            C, E, P = ({a[0][:10]: a[1] for a in m.get(k) or []} for k in ("CapMrktCurUSD", "CapMrktEstUSD", "PriceUSD"))
            f = lambda D, d: "%.3g" % D[d] if D.get(d) else "-"  # noqa: E731
            r.log("%s cmc(%s) %s | Cur %s Est %s | 2021-12-31 px %s Cur %s Est %s | 2025-06-30 Cur %s Est %s | Cur %s..%s Est %s..%s" % (
                s, day0, "%.3g" % S[x[0]][2] if x[0] in S else "-", f(C, day0), f(E, day0), f(P, "2021-12-31"), f(C, "2021-12-31"), f(E, "2021-12-31"), f(C, "2025-06-30"), f(E, "2025-06-30"),
                min(C, default="-"), max(C, default="-"), min(E, default="-"), max(E, default="-")))
        key = L.secret(("CMC_KEY", "CMC_API_KEY", "COINMARKETCAP_API_KEY"), "/justhodl/cmc/api-key")
        for d in ("2025-12-24", "2025-12-23", "2025-12-22"):
            try:
                j = L.http("https://pro-api.coinmarketcap.com/v1/cryptocurrency/listings/historical?date=%s&limit=1&convert=USD" % d, {"X-CMC_PRO_API_KEY": key})
                r.log("%s ok %s" % (d, j["data"][0]["last_updated"]))
            except Exception as e:  # noqa: BLE001
                r.log("%s %s" % (d, str(e)[-60:]))
        ks = [k for k in L.keys_under(L.CM) if "luna" in k or "terra" in k or "/sol" in k or "/doge" in k or "/avax" in k or "/dot" in k]
        r.log(json.dumps(ks))


if __name__ == "__main__":
    main()
