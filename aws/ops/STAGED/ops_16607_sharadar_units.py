"""ops 16607 (Sharadar page, Khalid Dec 24 01:57 UTC): are the page's units right? Compares figures that must agree (value against
shares times price, returns against prices) and prints only the factor between them, never a figure."""
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))


def main():
    from ops_report import report
    import sharadar_bank as B
    with report("ops_16607_sharadar_units") as r:
        s3 = B.s3c()
        f = lambda t, part: B.get_json(s3, "sharadar-bank/desk/t/%s/%s.json.gz" % (t, part), {}) or {}  # noqa: E731
        b = B.get_json(s3, "sharadar-bank/desk/board.json.gz", {}) or {}
        ix = {c: i for i, c in enumerate(b["columns"])}
        g = (B.get_json(s3, "sharadar-bank/desk/guide.json.gz", {}) or {}).get("tables") or {}
        r.log("METRICS words: %s" % json.dumps({k: [v[1][:160] if v[1] else None, v[2]] for k, v in (g.get("METRICS") or {}).items() if k.startswith(("return", "divid", "high52", "ma200d", "beta1"))}))
        r.log("SF3 value %s | units %s | SF3A shrvalue %s | shrunits %s" % tuple(json.dumps((g.get(t) or {}).get(k)) for t, k in (("SF3", "value"), ("SF3", "units"), ("SF3A", "shrvalue"), ("SF3A", "shrunits"))))
        r.log("SF2 value %s | DAILY marketcap %s | event names %s" % (json.dumps(g["SF2"].get("transactionvalue")), json.dumps(g["DAILY"].get("marketcap")), json.dumps(list((B.get_json(s3, "sharadar-bank/desk/guide.json.gz", {}) or {}).get("codes") or {})[:6])))
        rows = {x[0]: x for x in b["rows"]}
        for t in ("AAPL", "SPY"):
            p = f(t, "prices")["rows"]
            px = {x[0]: x for x in p}
            last, old = p[-1], next(x for x in reversed(p) if x[0] <= "2025-12-23")
            hold, tot = f(t, "holders"), f(t, "funds")
            q = hold["quarter"]
            qp = next(x for x in reversed(p) if x[0] <= q)
            top = hold["rows"][0]
            tr = tot["rows"][-1]
            r.log("%s: board on a year / total return from prices %.3f, / price only %.3f; holder value / (shares x price) %.6f; fund total value / (shares x price) %.6f; quarter %s against %s; holders %s against %s" % (
                t, rows[t][ix["y1"]] / (last[6] / old[6] - 1), rows[t][ix["y1"]] / (last[4] / old[4] - 1), top[2] / ((top[1] or 1) * qp[7]), tr[3] / ((tr[2] or 1) * qp[7]) * 1e3, q, tr[0], hold["n"], tr[1]))
            r.log("%s: board price equals the last close: %s; its high at or above the price: %s; yield between 0.001 and 0.05: %s; five years over one year sensible: %s" % (
                t, rows[t][ix["price"]] == last[4], rows[t][ix["hi"]] >= last[4], 0.001 < rows[t][ix["dy"]] < 0.05, abs(rows[t][ix["y5"]]) < 10))
        v, pr, fi = f("AAPL", "value"), f("AAPL", "prices")["rows"][-1], f("AAPL", "fin")
        c = {k: i for i, k in enumerate(fi["columns"])}
        z = fi["dims"]["ART"][-1]
        r.log("AAPL: market value in millions / (shares x price) %.3f; P/E from our two parts / Sharadar's %.3f; margin is a share: %s; statement periods end %s and come out later: %s" % (
            v["rows"][-1][1] * 1e6 / (z[c["shareswa"]] * pr[4]), v["rows"][-1][1] * 1e6 / z[c["netinc"]] / v["rows"][-1][3], 0 < z[c["grossmargin"]] < 1, z[0], z[1] > z[0]))
        i = f("AAPL", "insiders")
        x = next(y for y in i["rows"] if y[4] == "sold")
        r.log("insider value / (shares x price) %.3f; news rows with an unnamed code %d of %d" % (abs(x[7]) / (abs(x[5]) * x[6]), sum("code " in str(y[2]) for y in f("AAPL", "news")["rows"]), len(f("AAPL", "news")["rows"])))
        miss = [k for k in ("y1", "y5", "dy") if max(abs(y[ix[k]] or 0) for y in b["rows"] if y[ix["sp"]]) > 60]
        r.log("columns on the board with an S&P member beyond 6,000 percent: %s" % miss)


main()
