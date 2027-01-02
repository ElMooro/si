"""offline tests for justhodl-tool-verdicts (pure module, small made-up records of the same shape, no network)."""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))

import tv_core as C  # noqa: E402
import tv_studies as S  # noqa: E402

TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


def rule(a, b, c, d):
    return {"train": {"hold": {"cagr": 5.0, "sharpe": .3, "mdd": -50.0}, "rule": {"cagr": a, "sharpe": .4, "mdd": b}},
            "test": {"hold": {"cagr": 11.0, "sharpe": .7, "mdd": -34.0}, "rule": {"cagr": c, "sharpe": .7, "mdd": d}}}


def docs(vrp="edge"):
    return {C.QT: {"as_of": "2026-12-20", "record": {"regime": {"verdict": "risk", "spx": rule(4, -30, 7, -14)}, "hurst": {"verdict": "none"}},
                   "record_more": {"vrp": {"verdict": vrp, "spx": rule(8, -50, 11.3, -20)}}, "record_timing": {}},
            C.RV: {"as_of": "2026-12-18", "axes": [{"id": "risk", "verdict": "cuts risk"}, {"id": "dollar", "verdict": "no tested reading"}, {"id": "growth", "verdict": "weak edge", "train": {"hit": 80, "best_guess": 50}, "test": {"hit": 70, "called": 9, "best_guess": 55}}]},
            C.OF: {"methods": [{"id": "trend", "record": {"passed": True, "out": {"win": 57.0, "ev": .3, "n": 900}, "base_out": {"win": 55.0, "ev": .2}}}, {"id": "value", "record": {"passed": False}}]},
            "data/crisis-score.json": {"own_line": {"episodes_covered": 7, "episodes_hit": 7, "false_alarms": 2, "time_in_alarm_pct": 18.0}},
            "data/sell-rules.json": {"tally": {"mixed": 16, "hurts": 3}}}


def built(prev=None, **k):
    return C.build(docs(**k), S.STUDIES, prev, "2026-12-21T05:20:00+00:00")


def one(doc, i):
    return next(t for t in doc["tools"] if t["id"] == i)


@test
def every_word_maps_and_an_unknown_word_is_never_proven():
    assert C.norm("Cuts risk") == "risk" and C.norm("no edge") == "none" and C.norm("tested") == "edge" and C.norm("weak edge") == "weak"
    assert C.norm("too few picks") == "untested" and C.norm(None) == "untested" and C.norm("splendid") == "untested"
    assert C.GROUP["untested"] == "untested" and C.GROUP["none"] == "ref"


@test
def verdicts_come_from_the_tools_own_records():
    d = built()
    assert one(d, "vrp")["verdict"] == "edge" and one(d, "hmm")["verdict"] == "risk" and one(d, "hurst")["verdict"] == "none"
    assert one(d, "rv_dollar")["verdict"] == "untested" and one(d, "rv_growth")["group"] == "ref"
    assert one(d, "of_trend")["verdict"] == "edge" and one(d, "of_value")["verdict"] == "none" and one(d, "finder")["verdict"] == "edge"
    assert one(d, "crisis")["verdict"] == "risk" and one(d, "sell")["verdict"] == "none"
    assert "11.3% a year against 11.0%" in one(d, "vrp")["record"] and one(d, "vrp")["cmp"]["late"] == [[11.3, -20.0], [11.0, -34.0]]


@test
def a_changed_test_moves_the_tool_and_is_logged():
    a = built()
    b = built(prev=json.loads(json.dumps(a)), vrp="none")
    assert one(b, "vrp")["group"] == "ref" and b["icons"]["xvrp"]["g"] == "ref"
    assert b["changes"] == [{"date": "2026-12-21", "id": "vrp", "name": "Volatility risk premium", "from": "edge", "to": "none"}]
    c = built(prev=json.loads(json.dumps(b)), vrp="none")
    assert c["changes"] == b["changes"]


@test
def a_missing_record_keeps_the_last_verdict_and_says_so():
    a = built()
    d = docs()
    d[C.QT] = None
    b = C.build(d, S.STUDIES, json.loads(json.dumps(a)), "2026-12-22T05:20:00+00:00")
    v = one(b, "vrp")
    assert v["verdict"] == "edge" and v["stale"] is True and v["as_of"] == "2026-12-20" and "vrp" in b["missing"] and not b["changes"]
    n = C.build(d, S.STUDIES, None, "2026-12-22T05:20:00+00:00")
    assert one(n, "vrp")["verdict"] == "untested" and "could not be read" in one(n, "vrp")["record"]


@test
def a_section_shared_by_tools_of_two_groups_is_mixed_not_proven():
    rows = [dict(kind="tool", links=["/a.html"], verdict=v) for v in ("edge", "none")] + [dict(kind="tool", links=["/b.html"], verdict="edge"), dict(kind="rule", links=["/b.html"], verdict="none")]
    m = C.link_map(rows)
    assert m["/a.html"]["mixed"] is True and m["/a.html"]["n"] == {"edge": 1, "none": 1}
    assert m["/b.html"] == {"v": "edge", "g": "proven", "n": {"edge": 1}}
    assert "/chart.html" not in built()["links"]


@test
def counts_order_and_plain_words():
    d = built()
    assert sum(d["counts"].values()) == sum(1 for t in d["tools"] if t["kind"] == "tool") == sum(d["groups"].values())
    heads = [C.ORDER.index(t["verdict"]) for t in d["tools"] if t["kind"] == "tool"]
    assert heads == sorted(heads)
    ids = [t["id"] for t in d["tools"]]
    assert len(ids) == len(set(ids))
    assert d["bench"]["late"] == [11.0, -34.0]
    icons = [t["icon"] for t in d["tools"] if t["icon"]]
    assert len(icons) == len(set(icons))
    assert "\u2014" not in json.dumps(d, ensure_ascii=False)
    json.dumps(d, allow_nan=False)


@test
def private_notes_never_reach_the_list():
    d = docs()
    d["data/brain-check.json"] = {"counts": {"held": 2, "failed": 15}, "counts2": {"held": 9, "failed": 105}, "rules": [{"idea": "SECRET NOTE", "verdict": "held"}]}
    out = C.build(d, S.STUDIES, None, "2026-12-21T05:20:00+00:00")
    assert "11 of 131 rules" in one(out, "brain")["record"] and "SECRET NOTE" not in json.dumps(out)


@test
def strict_blocks_of_the_bloomberg_rounds_read_as_their_own_verdict():
    d = docs()
    blk = {"verdict": "fails", "cuts_risk": True, "words": "After costs, 2011 on: 1.4% a year against -2.1%.",
           "early": {"from": "1986-01", "net_ann": .05, "base_ann": .04, "net_worst": -.3, "base_worst": -.6},
           "late": {"net_ann": .014, "base_ann": -.021, "net_worst": -.31, "base_worst": -.81, "t": -.03}}
    d[C.FC] = {"generated_at": "2026-12-23T22:00:00+00:00", "record": {"equal": blk}}
    d[C.VB] = {"generated_at": "2026-12-23T22:00:00+00:00", "record": {"cheap": dict(blk, cuts_risk=False)}}
    d[C.FD] = {"generated_at": "2026-12-23T22:00:00+00:00", "record": {"strict": dict(blk, verdict="after_costs", cuts_risk=False, late=dict(blk["late"], net_ann=.114, base_ann=.092, t=2.8))}}
    out = C.build(d, S.STUDIES, None, "2026-12-23T22:10:00+00:00")
    fc, vb = one(out, "fcback"), one(out, "vbcheap")
    assert fc["verdict"] == "risk" and fc["strict"]["v"] == "still_risk" and fc["cmp"]["late"] == [[1.4, -31.0], [-2.1, -81.0]]
    assert vb["verdict"] == "none" and vb["strict"]["v"] == "fails"
    assert one(out, "mendgap")["verdict"] == "edge" and one(out, "mendgap")["strict"]["v"] == "after_costs"


@test
def crypto_tools_are_judged_on_their_own_tests():
    st = lambda a, w=-.7: {"ann": a, "worst": w, "sharpe": a}
    d = {"tested": 24, "hold": {"late": st(.16, -.81)}, "rules": [{"id": "halving", "name": "Halving", "sure": True, "late": st(.5)}],
         "picks": {"btc": {"early": st(.6), "late": st(.3)}, "rules": [{"plain": {"early": st(.7), "late": st(.1)}}]}}
    assert C.crypto_rules(d)["raw"] == "none"   # four halvings prove nothing
    d["rules"].append({"id": "mom28", "name": "Up over 4 weeks", "sure": True, "late": st(.31)})
    r = C.crypto_rules(d)
    assert C.norm(r["raw"]) == "risk" and "31% a year" in r["text"] and "worst fall of 70%" in r["text"]
    assert C.crypto_picks(d)["raw"] == "none" and "0 of 1" in C.crypto_picks(d)["text"]
    f = C.crypto_signs("miner")
    assert f({"tests": [{"name": "a", "verdict": "hint"}]})["raw"] == "none" and f({"tests": [{"name": "a", "verdict": "edge"}]})["raw"] == "weak edge" and f({}) is None



if __name__ == "__main__":
    ok = 0
    for fn in TESTS:
        try:
            fn()
            ok += 1
            print("ok  ", fn.__name__)
        except Exception as e:  # noqa: BLE001
            import traceback
            traceback.print_exc()
            print("FAIL", fn.__name__, e)
    print("%d tests passed of %d" % (ok, len(TESTS)))
    sys.exit(0 if ok == len(TESTS) else 1)
