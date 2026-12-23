"""The shared reader of the China money and credit reading, and the engines that took it (2026-12-07).

The owner, 2026-12-06: "Continue with these: What I'd add, in order" - 3. China money and credit (a repair).

justhodl-china-money banks the People's Bank of China's own monthly tables and publishes data/china-money.json.
aws/shared/china_money_read.py is the one reader of it. Three engines took it: the China liquidity engine carries the
reading as one declared, retained context read (its verdict and its reviewed fields are untouched); boom stage's China
pair gets its missing value leg from it; global tide's China leg shows the bank's money growth instead of whatever its
search of the liquidity document landed on. These are source-level and arithmetic facts; each engine's own tests hold
its handler.
"""
import ast
import gzip
import io
import json
import sys
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SHARED = ROOT / "aws" / "shared"
if str(SHARED) not in sys.path:
    sys.path.insert(0, str(SHARED))
import china_money_read as CR  # noqa: E402

LAMBDAS = ROOT / "aws" / "lambdas"


def reading(**changes):
    doc = json.loads(gzip.decompress((ROOT / "tests" / "fixtures" / "china-money.json.gz").read_bytes()))
    doc.update(changes)
    return doc


def made(doc):
    return date.fromisoformat(doc["generated_at"][:10])


def src(engine, name="lambda_function.py"):
    return "\n".join(line for line in (LAMBDAS / engine / "source" / name).read_text(encoding="utf-8").splitlines() if "\x40" not in line)


def test_the_book_reads_the_banks_reading_and_refuses_an_old_foreign_or_broken_one():
    doc = reading()
    day = made(doc)
    for raw in (doc, json.dumps(doc), json.dumps(doc).encode()):
        book = CR.parse(raw, today=day)
        assert book["ok"] and book["month"] == doc["month"] and book["age_days"] == 0 and book["stale"] is False
    assert CR.parse(doc, today=day + timedelta(days=CR.STALE_DAYS))["ok"]
    old = CR.parse(doc, today=day + timedelta(days=CR.STALE_DAYS + 1))
    assert not old["ok"] and "not used" in old["why"]
    assert not CR.parse(doc, today=day - timedelta(days=2))["ok"]                    # a reading from the future is not used either
    assert "not the China money" in CR.parse({"schema": "taiwan-revenue.v1"}, today=day)["why"]
    assert "could not be read" in CR.parse(b"{", today=day)["why"]
    assert CR.parse(reading(ok=False, why="the bank's site turned the engine away"), today=day)["why"] == "the bank's site turned the engine away"
    assert not CR.parse(reading(month=None), today=day)["ok"] and not CR.parse(reading(financing=None), today=day)["ok"]


def test_load_never_raises_and_asks_for_the_banks_one_document():
    doc, asked = reading(), []

    class S3:
        def get_object(self, **kw):
            asked.append((kw["Bucket"], kw["Key"]))
            return {"Body": io.BytesIO(json.dumps(doc).encode())}

    class Gone:
        def get_object(self, **kw):
            raise RuntimeError("AccessDenied")

    assert CR.load(S3(), today=made(doc))["ok"] and asked == [(CR.BUCKET, "data/china-money.json")]
    book = CR.load(Gone())
    assert book["ok"] is False and "not there" in book["why"]
    assert CR.brief(book) == {"ok": False, "why": book["why"], "source": CR.source(book)}
    assert CR.headline(book).startswith("No China money reading")
    assert CR.growth(book) is None and CR.acceleration(book)["average_pp"] is None and CR.brief(None)["ok"] is False


def test_the_brief_is_the_newest_months_figures_each_under_its_own_name():
    doc = reading()
    doc["money"]["m2"]["yoy_pct_12m_ago"], doc["money"]["m1"]["yoy_pct_12m_ago"] = 8.21, 6.17
    book = CR.parse(doc, today=made(doc))
    brief = CR.brief(book)
    assert brief["ok"] and brief["month"] == doc["month"] and brief["source"]["document"] == "data/china-money.json" and brief["source"]["page"] == "/china-money.html"
    for k in CR.MONEY:
        assert brief["money"][k]["yoy_pct"] == doc["money"][k]["yoy_pct"] and brief["money"][k]["level_trn"] == doc["money"][k]["level_trn"]
    assert brief["financing"]["stock_yoy_pct"] == doc["financing"]["stock_yoy_pct"] and brief["financing"]["trend"] == doc["financing"]["trend"]
    assert brief["financing"]["flow_year_to_date_trn"] == doc["financing"]["flow_year_to_date_trn"]
    assert brief["credit_impulse"]["definition"] == doc["credit_impulse"]["definition"] and brief["m1_less_m2_pp"] == doc["m1_less_m2_pp"]
    # money growth now less a year ago is its own measure and is never called the credit impulse
    acc = brief["money_growth_acceleration"]
    assert acc == {"m1_pp": round(doc["money"]["m1"]["yoy_pct"] - 6.17, 2), "m2_pp": round(doc["money"]["m2"]["yoy_pct"] - 8.21, 2),
                   "average_pp": round((doc["money"]["m1"]["yoy_pct"] - 6.17 + doc["money"]["m2"]["yoy_pct"] - 8.21) / 2, 2), "is_credit_impulse": False}
    assert CR.growth(book, "m2") == doc["money"]["m2"]["yoy_pct"] and CR.growth(book, "m9") is None
    assert CR.headline(book) == doc["headline"]
    # a figure that is not a plain number is left out, not passed on
    doc["money"]["m2"]["yoy_pct"] = "7.14"
    doc["financing"]["stock_yoy_pct"] = float("nan")
    odd = CR.brief(CR.parse(doc, today=made(doc)))
    assert odd["money"]["m2"]["yoy_pct"] is None and odd["financing"]["stock_yoy_pct"] is None
    assert len(json.dumps(brief)) < 2400                                               # small enough to ride in another engine's document


def test_the_reader_asks_no_provider_and_writes_nothing():
    text = (SHARED / "china_money_read.py").read_text(encoding="utf-8")
    assert "\x40" not in text
    tree = ast.parse(text)
    imported = {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names} | {n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
    assert imported == {"datetime", "json"}
    calls = {n.func.attr for n in ast.walk(tree) if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)}
    assert "put_object" not in calls and "urlopen" not in calls and "get_object" in calls


def test_only_the_bank_writes_the_reading_and_every_other_engine_reads_it_through_the_shared_reader():
    named = []
    for path in sorted(LAMBDAS.glob("*/source/*.py")):
        text = "\n".join(line for line in path.read_text(encoding="utf-8", errors="replace").splitlines() if "\x40" not in line)
        if "china-money.json" in text or "china_money_read" in text:
            named.append((path.parts[-3], path.name, "china_money_read" in text))
    engines = {e for e, _, _ in named}
    assert engines == {"justhodl-china-money", "justhodl-china-liquidity", "justhodl-boom-stage", "justhodl-global-tide",
                       "justhodl-gap-metrics"}, engines      # Dec 22 2026: China's M2 in the world money supply
    for engine, name, through_reader in named:
        assert engine == "justhodl-china-money" or through_reader, (engine, name)
    bank = "\n".join(src("justhodl-china-money", n) for n in ("lambda_function.py", "china_money.py", "pboc_tables.py"))
    assert "china_money_read" not in bank                                              # the bank does not read itself through the reader


def test_the_china_liquidity_engine_carries_the_reading_as_declared_context_and_its_verdict_is_untouched():
    store = src("justhodl-china-liquidity", "china_store.py")
    assert "CONTEXT=('data/china-money.json',)" in store and "'china_money_read.py')" in store.split("COMPILERS=")[1].split("\n")[0]
    assert "out['official_money']=official_money(beside,at)" in store
    assert "version='2.1.0'" in store and "portfolio_action='WAIT',regime='WAIT',**measurements.FLAGS)" in store
    assert "if not isinstance(held,dict) or set(held)!=set(CONTEXT):raise EvidenceError('Exact declared context reads required')" in store
    block = store.split("def official_money(beside,at):")[1].split("\ndef ")[0]
    assert "research_status='descriptive_official_statistics_context'" in block and "**measurements.FLAGS" in block
    # the reviewed fields are filled from the review alone, as before
    assert "out['money'].update(m1_yoy_pct=current(rows['MANMM101CNM189S'],'yoy','value'),m2_yoy_pct=current(rows['MYAGM2CNM189N'],'yoy','value')," in store
    assert "out['credit_impulse'].update(value_pp=None,is_proxy=False,signal=None," in store
    # the Lambda's own run argument is not shadowed by the context read
    run = store.split("\ndef _run(module,event=None,context=None,at=None,opener=None,diagnostic=None):")[1].split("\ndef ")[0]
    assert "\n    context=" not in run and "_emit_publication_outcome(raw_output,compilers,at,len(session.http),context)" in run


def test_boom_stage_takes_the_china_pairs_missing_value_leg_from_the_bank_and_keeps_a_release_figure_first():
    text = src("justhodl-boom-stage")
    assert any('VERSION = "%s"' % v in text for v in ("1.9.0", "1.10.0", "1.11.0")) and "china_money_read = None" in text    # 1.10.0 and 1.11.0 change the Korea pair only; the China pair is as 1.9.0 left it
    pair = text.split("# CN - broad economy (credit value vs port volume)")[1].split("pairs.append({")[0]
    assert 'if v_yoy3 is None and isinstance(cn_fin.get("flow_12m_yoy"), (int, float)):' in pair
    assert pair.index("v_yoy3 = round(100 * dv / prior, 1)") < pair.index("cn_fin = _china_financing(now)")
    fn = text.split("def _china_financing(now):")[1].split("\ndef ")[0]
    assert 'if brief.get("stale"):' in fn and "urllib" not in fn and "put_object" not in fn


def test_global_tides_china_leg_is_the_banks_money_growth_and_the_reviewed_exchange_rate():
    text = src("justhodl-global-tide")
    tree = ast.parse(text)
    space = {"china_money_read": CR}
    for name in ("_dig", "_plain", "_china_leg"):
        node = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name]
        assert len(node) == 1, name
        exec(compile(ast.Module(body=node, type_ignores=[]), "global-tide:" + name, "exec"), space)
    leg = space["_china_leg"]
    doc = reading()
    book = CR.parse(doc, today=made(doc))
    # the liquidity document as it stood on 2026-12-04: reviewed fields empty, an older calculation kept inside it
    liquidity = {"money": {"m1_yoy_pct": None, "m2_yoy_pct": None}, "currency": {"usd_cny": 6.6643, "cny_change_3m_pct": -0.84},
                 "legacy_calculation": {"money": {"m1_yoy_pct": 1.5, "m2_yoy_pct": 8.21}}}
    out = leg(liquidity, book)
    assert (out["m2_yoy_pct"], out["m1_yoy_pct"]) == (doc["money"]["m2"]["yoy_pct"], doc["money"]["m1"]["yoy_pct"])
    assert out["usdcny"] == 6.6643 and out["month"] == doc["month"] and out["financing_yoy_pct"] == doc["financing"]["stock_yoy_pct"]
    assert out["money_source"].startswith("People's Bank of China") and out["money_why"] is None and out["page"] == "/china-money.html"
    assert out["injection_score"] is None and out["stance"] is None                   # no score is made up: the tide's vote stays out
    # without the reading: the reviewed fields only - never the older calculation, never a change shown as the rate
    for missing in (None, {"ok": False, "why": "the China money reading was not there: NoSuchKey"}):
        bare = leg(liquidity, missing)
        assert (bare["m2_yoy_pct"], bare["m1_yoy_pct"], bare["usdcny"], bare["month"]) == (None, None, 6.6643, None)
        assert bare["money_why"] and bare["money_source"].startswith("China liquidity engine")
    assert leg({}, None)["usdcny"] is None
    # the handler no longer searches the liquidity document for money growth or the exchange rate
    handler = text.split("def lambda_handler(event, context):")[1]
    assert '_dig(cn, "m2_yoy"' not in text and '_dig(cn, "m1_yoy"' not in text and '_dig(cn, "usdcny"' not in text
    assert "china = _china_leg(cn, china_book)" in handler and '"version": "1.2.1"' in handler
    votes = handler.split("votes, parts = [], []")[1].split('out["gli"]')[0]
    assert "m2_yoy_pct" not in votes and "financing" not in votes and "credit_impulse" not in votes       # the leg's new figures enter no score
    page = "\n".join(line for line in (ROOT / "global-tide.html").read_text(encoding="utf-8").splitlines() if "\x40" not in line)
    assert "M2 YoY${C.month?' ('+esc(C.month)+')':''}" in page and 'href="/china-money.html"' in page
