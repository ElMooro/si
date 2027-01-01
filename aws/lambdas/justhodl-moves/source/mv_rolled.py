"""Two kinds of buying that are easily taken for the Fed's own purchases (Khalid, 2027-01-01: "fed is buying back treasuries at treasury
auction so i want daily buying amount and total amount"): what the Fed takes at Treasury auctions to replace holdings that fall due, by
auction day, and what the Treasury itself buys back from investors. The Fed's purchases in the market are in data/moves/fedbuy.json
(aws/shared/phone_fed.py). Treasury figures only. Pure."""
from datetime import date


def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def taken(rows):
    """{auction day: {what was sold: billions the Fed took on top of the sale}}; a sale that two lists hold counts once, the later list wins"""
    by = {}
    for r in rows:
        v, d = num(r.get("soma_accepted")), (r.get("auction_date") or "")[:10]
        if d and v is not None:
            t = str(r.get("security_term") or "") + (" TIPS" if r.get("inflation_index_security") == "Yes" else " floating" if r.get("floating_rate") == "Yes" else "")
            by[(d, r.get("security_type"), t)] = v / 1e9
    out = {}
    for (d, _k, t), v in by.items():
        if v > 0:
            out.setdefault(d, {})[t] = round(v, 3)
    return out


def added(rows, cut, digits=1):
    """[[month or year, billions, days]] from [[day, billions]]"""
    out = {}
    for d, v in rows:
        x = out.setdefault(d[:cut], [0.0, 0])
        x[0] += v
        x[1] += 1
    return [[k, round(v, digits), n] for k, (v, n) in sorted(out.items())]


def build(rows, operations, today=None):
    today = today or date.today().isoformat()
    by = {d: t for d, t in taken(rows).items() if d <= today}
    day = [[d, round(sum(t.values()), 2)] for d, t in sorted(by.items())]
    if len(day) < 500:
        return None
    ops = sorted([o["operation_date"][:10], round(num(o.get("accepted")) / 1e9, 3), round((num(o.get("offered")) or 0) / 1e9, 1), o.get("maturity_bucket")] for o in operations or [] if o.get("operation_date") and o["operation_date"] <= today and num(o.get("accepted")))
    back = [x[:2] for x in ops]
    return {"d": day[-1][0], "days": [[d, v, sorted(by[d].items(), key=lambda x: -x[1])] for d, v in day[-60:]][::-1], "months": added(day, 7), "years": added(day, 4), "from": day[0][0],
            "buyback": {"d": ops[-1][0], "days": ops[-40:][::-1], "months": added(back, 7, 2), "years": added(back, 4, 2), "from": ops[0][0], "total": round(sum(x[1] for x in ops), 1), "n": len(ops)} if ops else None}
