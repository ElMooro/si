"""ops 8002 - first fill of Khalid's private Sharadar bank (run again until it says done; each run ~50 minutes).

Order (progress kept in sharadar-bank/_state.json "backfill"):
  1. reference: TICKERS, SP500 history, all ACTIONS
  2. SF1 as-first-reported (ARQ quarters, ARY years), whole table, one bulk export each
  3. SEP stocks, SFP funds, DAILY valuations: one calendar year per bulk export, newest year first back to 1998,
     one file a day; delisted names' bars are also gathered into sharadar-bank/dead/<T>.json.gz
Never prints the key; stops at once if the key does not open this month's prices.
"""
from pathlib import Path
from datetime import date
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
FIRST_YEAR = 1998
BUDGET_S = 50 * 60


def main():
    from ops_report import report
    import sharadar_bank as B
    with report("ops_8002_sharadar_backfill") as r:
        t0 = time.time()
        acc = B.access()
        r.kv(access=acc)
        if acc != "paid":
            r.fail("key does not open this month's prices (%s); nothing done" % acc)
            return
        s3 = B.s3c()
        st = B.state(s3)
        bf = st.setdefault("backfill", {})
        if not bf.get("reference"):
            bf["reference"] = {"tickers": B.bank_tickers(s3), "sp500": B.bank_sp500(s3),
                               "actions": B.bank_actions(s3, B.export_rows("ACTIONS", {}))}
            B.save_state(s3, st)
        r.kv(reference=bf["reference"])
        dead = set(B.dead_tickers(s3))
        for dim in ("ARQ", "ARY"):
            k = "sf1_" + dim.lower()
            if bf.get(k) or time.time() - t0 > BUDGET_S:
                continue
            rows, n = [], 0
            for row in B.export_rows("SF1", {"dimension": dim}):
                rows.append(row)
                if len(rows) >= 50000:
                    n += B.bank_sf1(s3, rows)
                    rows = []
            n += B.bank_sf1(s3, rows)
            bf[k] = {"tickers_written": n, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
            B.save_state(s3, st)
            r.log("SF1 %s banked (%d ticker writes)" % (dim, n))
        this_year = date.today().year
        for table, cols in (("SEP", B.SEP_COLS), ("SFP", B.SEP_COLS), ("DAILY", B.DAILY_COLS)):
            done = set(bf.get(table.lower() + "_years") or [])
            for y in range(this_year, FIRST_YEAR - 1, -1):
                if y in done:
                    continue
                if time.time() - t0 > BUDGET_S:
                    break
                by, n = {}, [0]

                def stream():
                    for x in B.export_rows(table, {"date.gte": "%d-01-01" % y, "date.lte": "%d-12-31" % y}):
                        n[0] += 1
                        if table == "SEP" and x.get("ticker") in dead:
                            by.setdefault(x["ticker"], []).append(
                                [x["date"][:10]] + [B.num(x.get(c)) for c in ("open", "high", "low", "close", "volume", "closeadj")])
                        yield x
                got = B.bank_days(s3, table, stream(), cols, merge=(y == this_year))
                if by:
                    B.append_dead(s3, by)
                done.add(y)
                bf[table.lower() + "_years"] = sorted(done)
                B.save_state(s3, st)
                r.log("%s %d: %d rows, %d days, %d delisted names" % (table, y, n[0], len(got), len(by)))
        need = {t: [y for y in range(FIRST_YEAR, this_year + 1) if y not in set(bf.get(t.lower() + "_years") or [])]
                for t in ("SEP", "SFP", "DAILY")}
        left = {t: len(v) for t, v in need.items()}
        sf1_left = [d for d in ("arq", "ary") if not bf.get("sf1_" + d)]
        r.kv(years_left=left, sf1_left=sf1_left)
        if not any(left.values()) and not sf1_left:
            bf["done_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            B.save_state(s3, st)
            r.ok("backfill done")
        else:
            r.ok("progress saved; run again to continue")


if __name__ == "__main__":
    main()
