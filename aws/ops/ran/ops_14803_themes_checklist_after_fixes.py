"""ops 14803 - corrected theme heat, pick models, buy checklist, sell signals, then tool verdicts and best trades, and the engines that ran out of time"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
AFTER = "2026-12-22T01:34:04+00:00"


def main():
    from _run_chain import run
    from ops_report import report
    with report("ops_14803_themes_checklist_after_fixes") as r:
        r.heading("ops 14803 - corrected theme heat, pick models, buy checklist, sell signals, then tool verdicts and best trades, and the engines that ran out of time")
        bad, doc = run(r, [
            [("justhodl-theme-heat", {}, "data/theme-heat.json"), ("justhodl-pick-models", {}, "data/pick-models.json"), ("justhodl-sell-rules", {}, "data/sell-signals.json"),
             ("justhodl-top-signals", {}, "data/top-signals.json"), ("justhodl-bottom-signals", {}, "data/bottom-signals.json"), ("justhodl-blackswan-watch", {}, "data/blackswan-watch.json"),
             ("justhodl-opportunity-screener", {}, "screener/opportunity-screener.json"), ("justhodl-portfolio-builder", {}, "data/portfolio-builder.json")],
            [("justhodl-buy-check", {}, "data/buy-check/screener.json")],
            [("justhodl-tool-verdicts", {}, "data/tool-verdicts.json")],
            [("justhodl-best-trades", {"rewrite": True}, "data/best-trades.json")]
        ], code_after=AFTER)
        h = doc("data/theme-heat.json")
        r.log("themes: %s" % [(t.get("name"), t.get("heat"), t.get("state")) for t in (h.get("themes") or [])[:12]])
        r.log("theme coverage: %s" % str(h.get("coverage"))[:1500])
        b = doc("data/buy-check.json")
        for x in b["macro"]["rules"]:
            r.log("rule %s %s: %s" % (x["id"], x["ok"], x["why"][:300]))
        sc = b["screener"]
        r.log("screener: %s" % {k: sc.get(k) for k in ("screened", "stocks", "etfs", "assets", "fits", "top", "near", "status", "seconds")})
        rows = doc("data/buy-check/screener.json")["rows"]
        r.log("lean buy %d, funds and markets among them: %s" % (sum(1 for x in rows if x["lean"] == "lean buy"), [x["name"] for x in rows if x["lean"] == "lean buy" and x["kind"] != "stock"][:40]))
        r.log("notes: %s" % b.get("inputs_missing"))
        t = doc("data/best-trades.json")
        r.log("best trades: %s" % str({k: t.get(k) for k in ("as_of", "picks", "none_qualified", "ranked_late")})[:2500])
        r.log("sell pairs: %s" % [(x["t"], x["px"], x["v"]) for x in doc("data/sell-signals.json")["rows"] if x["cls"] == "currency"])
        for k in ("top-signals", "bottom-signals", "blackswan-watch"):
            x = doc("data/%s.json" % k)
            r.log("%s: resolved %s of %s" % (k, x.get("n_resolved"), x.get("n_symbols") or x.get("n_members")))
        if bad:
            r.fail("not finished: %s" % ", ".join(bad))
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
