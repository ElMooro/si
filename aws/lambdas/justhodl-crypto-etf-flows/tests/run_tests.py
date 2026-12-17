import os
import sys
import unittest
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import ef_build as B  # noqa: E402


def page(rows, funds=("IBIT", "FBTC", "GBTC")):
    head = "<tr><th></th>" + "".join("<th><span>%s</span></th>" % f for f in funds) + "<th>Total</th></tr>"
    fee = "<tr><td>Fee</td>" + "".join("<td>0.25%</td>" for _ in funds) + "<td></td></tr>"
    body = ""
    for d, vals in rows:
        cells = "".join("<td><span class='tabletext'>%s</span></td>" % v for v in vals)
        nums = [B.parse_musd(v) for v in vals]
        tot = sum(x for x in nums if x is not None)
        body += "<tr><td><span>%s</span></td>%s<td>%s</td></tr>" % (d, cells, ("(%.1f)" % -tot) if tot < 0 else "%.1f" % tot)
    foot = "<tr><td>Total</td>" + "".join("<td>1.0</td>" for _ in funds) + "<td>3.0</td></tr>"
    return "<html><table class='etf'>%s%s%s%s</table><table><tr><td>x</td></tr></table></html>" % (head, fee, body, foot)


def days(n, start=date(2024, 1, 11)):
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


class T(unittest.TestCase):
    def test_numbers(self):
        self.assertEqual(B.parse_musd("111.7"), 111.7)
        self.assertEqual(B.parse_musd("(95.1)"), -95.1)
        self.assertEqual(B.parse_musd("1,234.5"), 1234.5)
        self.assertIsNone(B.parse_musd("-"))
        self.assertIsNone(B.parse_musd(""))
        self.assertEqual(B.parse_day("11 Jan 2024"), "2024-01-11")

    def test_parse_skips_footer_and_fee(self):
        t = B.parse_farside(page([("11 Jan 2024", ["111.7", "227.0", "(95.1)"]), ("12 Jan 2024", ["386.0", "-", "(484.1)"])]))
        self.assertEqual(t["funds"], ["IBIT", "FBTC", "GBTC"])
        self.assertEqual([r["date"] for r in t["rows"]], ["2024-01-11", "2024-01-12"])
        self.assertEqual(t["rows"][0]["f"]["GBTC"], -95.1)
        self.assertIsNone(t["rows"][1]["f"]["FBTC"])
        self.assertEqual(t["checked"], 2)
        self.assertEqual(t["mismatch"], 0)
        self.assertAlmostEqual(B.day_total(t["rows"][0]), (111.7 + 227.0 - 95.1) * 1e6)

    def test_partial_last_day_left_out(self):
        t = B.parse_farside(page([("11 Jan 2024", ["10", "5", "(1)"]), ("12 Jan 2024", ["-", "5", "(1)"])]))
        rows, partial = B.complete_rows(t["rows"], ["IBIT", "FBTC", "GBTC"])
        self.assertEqual(len(rows), 1)
        self.assertEqual(partial, ["2024-01-12"])

    def test_leg_numbers(self):
        ds = days(400)
        rows = []
        for i, d in enumerate(ds):
            rows.append((d.strftime("%d %b %Y"), ["%.1f" % (10 + (i % 7)), "5.0", "(2.0)" if i % 3 else "0.0"]))
        t = B.parse_farside(page(rows))
        px = {}
        d0 = ds[0]
        for k in range(600):
            dd = d0 + timedelta(days=k)
            px[dd.isoformat()] = 40000 + 50 * k + (300 if k % 9 == 0 else 0)
        leg = B.build_leg(t, px, "BTC", ["IBIT"], ds[-1].isoformat(), {"IBIT": "iShares Bitcoin Trust"})
        vals = [B.day_total(r) for r in t["rows"]]
        self.assertEqual(leg["cum_30d_usd"], round(sum(vals[-30:])))
        self.assertEqual(leg["cum_since_launch_usd"], round(sum(vals)))
        self.assertEqual(leg["first_date"], "2024-01-11")
        self.assertEqual(leg["funds"][0]["etf"], "IBIT")
        self.assertEqual(leg["funds"][0]["name"], "iShares Bitcoin Trust")
        self.assertEqual(leg["streak"]["direction"], "inflow")
        self.assertIsNotNone(leg["yoy"])
        self.assertEqual(len(leg["_history"]), 400)
        self.assertEqual(leg["_history"][-1]["cum_usd"], round(sum(vals)))
        self.assertIn(leg["event_study"]["verdict"], ("INSUFFICIENT", "CONFIRMED_STRONG", "CONFIRMED", "INVERTED", "INCONCLUSIVE"))
        for k in ("flow_today_usd", "cum_5d_usd", "cum_30d_pctile", "regime", "n_etfs", "top_inflow", "top_outflow", "last_date"):
            self.assertIn(k, leg)

    def test_fmp_estimate(self):
        mc = {"2024-01-11": 100.0 * 10, "2024-01-12": 110.0 * 11}
        px = {"2024-01-11": 10.0, "2024-01-12": 11.0}
        f = B.fmp_flows(mc, px)
        self.assertAlmostEqual(f["2024-01-12"], 10 * 11.0)

    def test_compare(self):
        a = {str(i): float(i % 5) for i in range(40)}
        c = B.compare(a, dict(a))
        self.assertEqual(c["days"], 40)
        self.assertAlmostEqual(c["corr"], 1.0)


if __name__ == "__main__":
    unittest.main(verbosity=1)
