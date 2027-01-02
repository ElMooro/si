#!/usr/bin/env python3
"""ops 7310 - read only, re-runnable: the China money and credit bank's own code on the People's Bank's real pages,
a whole first fill (2016 to this year) kept in memory - nothing written.

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - 3. China money and credit (a repair).

From the checkout: justhodl-china-money 1.0.0 runs in its dry mode against the real bucket (read) and the bank's site
(about 67 requests, one a second, asked as ourselves). The report shows what it would publish, the largest rows, and
checks the figures against each other. Nothing is written; no function is run in AWS; no key is read.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-china-money" / "source"))
NAME = "ops_7310_china_money_bank_dry_run"
BUCKET = "justhodl-dashboard-live"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


class ReadOnly:
    def __init__(self, s3):
        self.s3, self.puts = s3, {}

    def get_object(self, **kw):
        return self.s3.get_object(**kw)

    def put_object(self, Bucket, Key, Body, **kw):  # noqa: N803
        self.puts[Key] = Body


def main():
    import boto3
    from ops_report import report
    import lambda_function as L
    import china_money as M
    bad = []
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1200])
            if not ok:
                bad.append(text)

        r.heading("ops 7310 - justhodl-china-money %s, a first fill in memory, %s UTC" % (M.VERSION, now.strftime("%Y-%m-%d %H:%M")))
        s3 = ReadOnly(boto3.client("s3", region_name="us-east-1"))
        lines = []
        out = L.run(s3, L.ask, dry=True, log=lines.append)
        doc = out.get("document") or {}
        r.section("1. the run")
        r.log("requests %s, refused %s, stopped %s; years still to fetch %s; figures changed in %d tables" % (
            out.get("requests"), out.get("refused"), out.get("stopped"), out.get("years_still_to_fetch"), len(out.get("figures_changed") or {})))
        for p in out.get("problems") or []:
            r.warn("problem: %s" % clean(p)[:260])
        check(not s3.puts and out.get("objects_written") == 0, "the dry mode writes nothing (%d writes caught)" % len(s3.puts))
        check(doc.get("ok") is True and not out.get("problems"), "every year from %d was read without a problem: %s" % (M.FIRST_YEAR, doc.get("held")))
        held = doc.get("held") or {}
        check(held.get("first_month") == "%d-01" % M.FIRST_YEAR and (held.get("months_of_money") or 0) >= 128 and held.get("months_of_money") == held.get("months_of_financing_stock"),
              "money and the financing stock cover the same months, from %s: %s and %s; flow %s" % (
                  held.get("first_month"), held.get("months_of_money"), held.get("months_of_financing_stock"), held.get("months_of_financing_flow")))

        r.section("2. the reading it would publish")
        r.log(clean(doc.get("headline")))
        r.log("month %s, %s months behind, stale %s" % (doc.get("month"), doc.get("months_behind"), doc.get("stale")))
        for k in M.MONEY:
            r.log("   %s: %s" % (k, json.dumps((doc.get("money") or {}).get(k))))
        r.log("   narrow less broad money growth: %s points" % doc.get("m1_less_m2_pp"))
        r.log("   financing: %s" % json.dumps(doc.get("financing")))
        r.log("   credit impulse: %s" % json.dumps({k: v for k, v in (doc.get("credit_impulse") or {}).items() if k != "definition"}))
        r.log("components, largest balance first:")
        for c in doc.get("components") or []:
            r.log("   %-52s balance %7s trn (%5s%% of all) growth %6s%% | month %7s | 12 months %6s (change %s)" % (
                c["name"][:52], c["stock_trn"], c["share_of_stock_pct"], c["stock_yoy_pct"], c["flow_month_trn"], c["flow_12m_trn"], c["flow_12m_change_trn"]))
        h = doc.get("history") or {}
        months = h.get("months") or []
        r.log("history: %d months %s .. %s" % (len(months), months[:1], months[-1:]))
        for name in ("m2_yoy", "m1_yoy", "financing_stock_yoy", "financing_other_than_government_bonds_yoy", "financing_flow_12m_trn", "credit_impulse_pp"):
            series = h.get(name) or []
            filled = [(m, v) for m, v in zip(months, series) if v is not None]
            lo = min(filled, key=lambda x: x[1]) if filled else None
            hi = max(filled, key=lambda x: x[1]) if filled else None
            r.log("   %-42s %3d of %d months | first %s | lowest %s | highest %s | last six %s" % (name, len(filled), len(months), filled[:1], lo, hi, [v for _, v in filled[-6:]]))

        r.section("3. the figures against each other")
        comp = doc.get("components") or []
        total = (doc.get("financing") or {}).get("stock_trn")
        parts = sum(c["stock_trn"] for c in comp if c.get("stock_trn") is not None)
        check(total and abs(parts - total) <= 0.006 * total, "the components' balances add up to the total: %.2f against %s trillion yuan" % (parts, total))
        f12 = (doc.get("financing") or {}).get("flow_12m_trn")
        parts12 = sum(c["flow_12m_trn"] for c in comp if c.get("flow_12m_trn") is not None)
        # the table lists the total and "of which" ten components: the total also holds items the bank does not itemise (about 4% of a year's flow on 2026-12-07)
        check(f12 and 0.90 * f12 <= parts12 <= 1.001 * f12, "the ten itemised components' twelve-month flows are most of the total and never more than it: %.2f of %s trillion yuan" % (parts12, f12))
        yoy, growth = h.get("m2_yoy") or [], h.get("financing_stock_yoy") or []
        sane = [v for v in yoy if v is not None]
        check(sane and 5.0 <= min(sane) and max(sane) <= 15.0, "broad money growth stays in a believable range over the whole history: %s to %s percent" % (min(sane or [0]), max(sane or [0])))
        sane = [v for v in growth if v is not None]
        check(sane and 6.0 <= min(sane) and max(sane) <= 15.0, "financing growth (the bank's own) likewise: %s to %s percent" % (min(sane or [0]), max(sane or [0])))
        m1 = dict(zip(months, h.get("m1_yoy") or []))
        r.log("narrow money growth through the change of definition: %s" % {m: m1.get(m) for m in ("2024-06", "2024-12", "2025-01", "2025-02", "2025-06", "2025-12", "2026-01")})
        jumps = [(a, y, x) for (a, x), (_, y) in zip(list(m1.items())[1:], list(m1.items())[:-1]) if x is not None and y is not None and abs(x - y) > 4.0]
        r.log("narrow money growth's leaps of more than four points from one month to the next: %s" % jumps[:14])
        check(not [j for j in jumps if j[0][5:7] not in ("01", "02", "03")], "outside the New Year months (January to March) narrow money growth never leaps four points in a month: %s" % [j for j in jumps if j[0][5:7] not in ("01", "02", "03")][:6])
        stock = dict(zip(months, growth))
        own = dict(zip(months, h.get("financing_flow_12m_trn") or []))
        r.log("the bank's stated growth beside twelve months of its flows over the balance a year earlier is told by the impulse; last three impulses: %s" % (h.get("credit_impulse_pp") or [])[-3:])
        r.log("tables read for this year: %s" % clean(json.dumps(doc.get("tables"), ensure_ascii=False))[:700])
        r.log("the reading is %s bytes; engine log line: %s" % (format(len(json.dumps(doc, ensure_ascii=False).encode()), ","), clean(lines[-1] if lines else "")[:500]))
        _ = stock, own

        r.section("Verdict")
        if bad:
            r.fail("%d checks failed" % len(bad))
        else:
            r.ok("dry run clean: nothing written, no function run in AWS")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
