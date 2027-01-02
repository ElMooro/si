"""ops 14802 - corrected quant tools, combined score, regime verdict and final decisions, first run"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
AFTER = "2026-12-22T01:34:04+00:00"


def main():
    from _run_chain import run
    from ops_report import report
    with report("ops_14802_decisions_after_fixes") as r:
        r.heading("ops 14802 - corrected quant tools, combined score, regime verdict and final decisions, first run")
        bad, doc = run(r, [
            [("justhodl-quant-tools", {}, "data/quant-tools.json"), ("justhodl-commodity-curves", {}, "data/commodity-curves.json"), ("eia-energy-agent", {}, "data/eia-energy.json")],
            [("justhodl-combined-score", {}, "data/combined-score.json")],
            [("justhodl-regime-verdict", {}, "data/regime-verdict.json")],
            [("justhodl-decision-desk", {}, "data/decision-desk.json")]
        ], code_after=AFTER)
        m = doc("data/quant-tools/market.json")["now"]
        r.log("market now: %s" % {k: v for k, v in m.items() if k in ("vrp", "credit")})
        c = doc("data/combined-score.json")
        r.log("combined S&P: %s verdict %s prices to %s" % ({k: c["spx"].get(k) for k in ("score", "read", "as_of", "month")}, c["record"].get("spx_verdict"), c.get("prices_to")))
        r.log("board: %s" % [(b["id"], b["score"], b["read"], b["as_of"]) for b in c["board"]])
        v = doc("data/regime-verdict.json")
        for a in v["axes"]:
            r.log("axis %s: %s | %s | p %s n %s any %s | agree %s | test %s" % (a["id"], a["label"], a["verdict"], a["p_up"], a.get("p_n"), a.get("p_any"), a["agreement"], a["test"]))
        r.log("risk timing: %s" % v["record"]["risk_timing"])
        d = doc("data/decision-desk.json")
        for t in d["topics"]:
            tm = ((t.get("record") or {}).get("timing") or {}).get("test") or {}
            te = (t.get("record") or {}).get("test") or {}
            r.log("topic %s: %s | grade %s %s counted %s | p %s n %s any %s | ic %s t %s down %s all %s | rule %s hold %s even %s" % (
                t["id"], t["label"], t["grade"], t["verdict"], t.get("counted"), t.get("p_up"), t.get("p_n"), t.get("p_any"), te.get("ic"), te.get("t"), te.get("avg_when_down"), te.get("avg_all"),
                tm.get("sharpe_rule"), tm.get("sharpe_hold"), tm.get("even")))
        r.log("conclusion: %s" % d["conclusion"]["text"])
        if bad:
            r.fail("not finished: %s" % ", ".join(bad))
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
