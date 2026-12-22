"""ops 14813 - alarm boards without ex-dividend days, exchange flows without the exchanges' own wallet moves, Booking on a year"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
AFTER = "2026-12-22T02:38:30+00:00"


# engines that only read corrected files: no new code of their own
SAME = ("crypto-confluence", "allocator", "canary-warroom", "regime-conditional-router", "domain-barometers")


def J(fn, key=None):
    return ("justhodl-" + fn, {}, "data/%s.json" % (key or fn))


def main():
    from _run_chain import run
    from ops_report import report
    boards = ["top-signals", "bottom-signals", "dxy-predict", "blackswan-watch", "liq-indicators", "macro-predict", "liquidity-reversal"]
    with report("ops_14813_payouts_wallet_moves_strength") as r:
        r.heading("ops 14813 - payouts, wallet moves, strength")
        bad, doc = run(r, [
            [J("crypto-exchange-flows"), J("coinbase-premium"), J("altseason"), J("strength")],
            [J(b) for b in boards[:4]], [J(b) for b in boards[4:]],
            [J("crypto-confluence")] + [J(x) for x in SAME[1:]]], code_after=AFTER, same=["justhodl-" + x for x in SAME])
        x = doc("data/crypto-exchange-flows.json")
        for c in ("btc", "eth"):
            r.log("%s: %s" % (c, {k: (x.get(c) or {}).get(k) for k in ("cum_30d", "cum_30d_pctile", "regime", "own_wallet_moves_30d", "own_wallet_moves_total")}))
        r.log("coinbase premium, CryptoQuant leg: %s" % (doc("data/coinbase-premium.json").get("cq_premium")))
        for b in boards:
            d = doc("data/%s.json" % b)
            r.log("%s: %s" % (b, d.get("strip")))
        s = doc("data/strength.json")
        found = []

        def walk(o):
            if isinstance(o, dict):
                if "BKNG" in (o.get("t"), o.get("ticker"), o.get("symbol")) and len(found) < 2:
                    found.append({k: v for k, v in o.items() if isinstance(v, (int, float, str))})
                for v in o.values():
                    walk(v)
            elif isinstance(o, list):
                for v in o:
                    walk(v)
        walk(s)
        r.log("strength, BKNG: %s" % str(found)[:900])
        if bad:
            r.fail("not finished: %s" % ", ".join(bad))
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
