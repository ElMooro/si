"""The two shared readers of 2026-12-07 and the engines that took them.

The owner, of the borrow bank and the Taiwan monthly-sales bank: "Now add them to the corresponding engines".

aws/shared/borrow_read.py is the one reader of the CLOSED borrow table (it lives outside data/; its publisher states no
terms for republishing it): an engine may use any ticker in its arithmetic and may publish the reading for the rows on
its own boards only. aws/shared/taiwan_read.py is the one reader of the published Taiwan reading. These are source-level
and arithmetic facts; each engine's own tests hold its handler.
"""
import ast
import gzip
import io
import json
import re
import sys
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SHARED = ROOT / "aws" / "shared"
if str(SHARED) not in sys.path:
    sys.path.insert(0, str(SHARED))
import borrow_read as BR  # noqa: E402
import taiwan_read as TR  # noqa: E402

DAY = date(2026, 12, 7)
BORROW_ENGINES = ("justhodl-fails-to-deliver", "justhodl-short-book")
TAIWAN_ENGINES = ("justhodl-ai-infra-stack", "justhodl-apac-flows")


def src(engine, name="lambda_function.py"):
    return (ROOT / "aws" / "lambdas" / engine / "source" / name).read_text(encoding="utf-8")


def function(engine, name, space):
    """One function of an engine's entry file, compiled alone into `space` (the module itself is not imported: its
    import reaches for AWS and installs provider shims)."""
    tree = ast.parse(src(engine))
    node = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name]
    assert len(node) == 1, "%s has one %s" % (engine, name)
    exec(compile(ast.Module(body=node, type_ignores=[]), "%s:%s" % (engine, name), "exec"), space)  # noqa: S102
    return space[name]


class Bucket:
    def __init__(self, objects):
        self.objects, self.asked = objects, []

    def get_object(self, Bucket, Key):  # noqa: N803
        self.asked.append(Key)
        if Key not in self.objects:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.objects[Key])}


def table(day="2026-12-04", rows=None):
    rows = rows if rows is not None else {"GME": [1.83, 1.8, 3400000, 0, 0.1, 0.2, -12.5, 9], "BRK.B": [0.25, 3.6, 10000000, 1, 0.0, 0.0, None, 9],
                                          "DEAR": [64.0, -60.4, 800, 0, 4.0, 22.0, -70.0, 9], "THIN": [0.9, 2.7, 5000, 0, None, None, None, 1]}
    return gzip.compress(json.dumps({"engine": "justhodl-borrow-bank", "schema": "borrow-latest.v1", "day": day, "sessions_held": 9, "columns": list(BR.FIELDS),
                                     "us": {"tickers": len(rows), "fee_median": 1.22, "fee_over_10": 1, "fee_over_50": 1, "file_time_new_york": day + " 14:41:21"},
                                     "rows": rows}).encode())


def taiwan_doc():
    return json.loads(gzip.decompress((ROOT / "tests" / "fixtures" / "taiwan-revenue.json.gz").read_bytes()))


# ---- the borrow reader ----------------------------------------------------------------------------------------------

def test_the_borrow_book_reads_the_banks_table_and_refuses_an_old_or_foreign_one():
    book = BR.parse(table(), today=DAY)
    assert book["ok"] and (book["day"], book["age_days"], book["tickers"], book["fee_median"]) == ("2026-12-04", 3, 4, 1.22)
    assert BR.parse(gzip.decompress(table()), today=DAY)["ok"], "plain bytes read as well as gzip"
    assert BR.parse(table(), today=DAY + timedelta(days=BR.STALE_DAYS - 3))["ok"], "a long weekend is not stale"
    for raw in (table(day="2026-11-20"), table(day="2027-01-05"), table(rows={}), b"junk", b"", gzip.compress(b"[1,2]"),
                gzip.compress(json.dumps({"schema": "borrow-day.v1", "day": "2026-12-04", "rows": {"A": [1, 1, 1, 0]}}).encode())):
        got = BR.parse(raw, today=DAY)
        assert got["ok"] is False and got["why"] and got["rows"] == {}, got.get("why")


def test_load_never_raises_and_asks_for_the_banks_one_object():
    db = Bucket({BR.LATEST: table(day=date.today().isoformat())})
    assert BR.load(db)["ok"] and db.asked == ["borrow-bank/us/latest.json.gz"]
    missing = BR.load(Bucket({}))
    assert missing["ok"] is False and "was not there" in missing["why"] and BR.look(missing, "GME") is None
    assert not BR.LATEST.startswith("data/"), "the table is outside the published folder"


def test_one_ticker_reads_as_named_fields_under_any_spelling_of_a_share_class():
    book = BR.parse(table(), today=DAY)
    assert BR.look(book, "gme") == {"fee": 1.83, "rebate": 1.8, "available": 3400000, "capped": False, "fee_1d": 0.1, "fee_5d": 0.2, "available_5d_pct": -12.5, "days": 9}
    for spelling in ("BRK.B", "BRK-B", "BRK/B", "brk b"):
        assert BR.look(book, spelling)["capped"] is True, spelling
    assert [BR.key(x) for x in ("BRK-B", "RDS/A", "ABC-DEF", "T", " msft ", None, "A-1")] == ["BRK.B", "RDS.A", "ABC-DEF", "T", "MSFT", "", "A-1"]
    assert BR.look(book, "NOPE") is None and BR.look({}, "GME") is None and BR.look(None, "GME") is None


def test_bands_carry_and_the_two_flags():
    assert [BR.level(f) for f in (0.25, 1.0, 4.99, 5.0, 10.0, 25.0, 50.0, 100.0, 843.0)] == [
        "under 1%", "1 to 5%", "1 to 5%", "5 to 10%", "10 to 25%", "25 to 50%", "50 to 100%", "over 100%", "over 100%"]
    assert BR.level(None) is None and BR.level(True) is None and BR.level("12") is None
    assert BR.carry_pct(36.5, 30) == 3.0 and BR.carry_pct(73.0, 91) == 18.2 and BR.carry_pct(None, 30) is None and BR.carry_pct(10.0, 0) is None
    book = BR.parse(table(), today=DAY)
    assert [BR.is_dear(BR.look(book, t)) for t in ("GME", "DEAR", "NOPE")] == [False, True, False]
    assert [BR.is_scarce(BR.look(book, t)) for t in ("GME", "DEAR", "THIN", "BRK.B", "NOPE")] == [False, True, True, False, False]


def test_an_excerpt_is_the_rows_asked_for_and_more_than_an_excerpt_is_refused():
    book = BR.parse(table(), today=DAY)
    assert sorted(BR.excerpt(book, ["GME", "NOPE", "GME", "DEAR"])) == ["DEAR", "GME"]
    assert len(BR.excerpt(book, ["T%d" % i for i in range(BR.MOST)])) == 0
    for most in (BR.MOST, 10 ** 6):
        try:
            BR.excerpt(book, ["T%d" % i for i in range(BR.MOST + 1)], most=most)
        except ValueError as exc:
            assert "never the table" in str(exc)
        else:
            raise AssertionError("more tickers than an excerpt may carry were handed over (most=%s)" % most)
    assert BR.MOST <= 800 and BR.MOST < 0.05 * 19212, "an excerpt is a small part of the table"
    note = BR.source(book, shown=2)
    assert "rows" not in note and note["tickers_shown"] == 2 and "indicative" in note["rule"] and "not a quote" in note["rule"]


# ---- the Taiwan reader ----------------------------------------------------------------------------------------------

def test_the_taiwan_book_reads_the_reading_and_refuses_an_old_or_foreign_one():
    doc = taiwan_doc()
    made = date.fromisoformat(doc["generated_at"][:10])
    book = TR.parse(doc, today=made)
    assert book["ok"] and book["month"] == doc["month"]
    assert TR.parse(json.dumps(doc).encode(), today=made + timedelta(days=TR.STALE_DAYS))["ok"]
    for bad, today in ((doc, made + timedelta(days=TR.STALE_DAYS + 1)), (dict(doc, schema="other"), made), (dict(doc, ok=False, why="no month is whole yet"), made),
                       (b"junk", made), (None, made), ([], made)):
        got = TR.parse(bad, today=today)
        assert got["ok"] is False and got["why"], got
    assert TR.load(Bucket({}))["ok"] is False
    assert TR.brief({"ok": False, "why": "x"}) == {"ok": False, "source": TR.source({"ok": False, "why": "x"}), "why": "x"}
    assert TR.pulse({}) is None and TR.groups({}) == [] and TR.companies(None) == [] and TR.filing({}) is None and TR.headline({}) is None


def test_the_brief_is_the_chain_its_groups_its_largest_companies_and_the_month_being_filed():
    doc = taiwan_doc()
    book = TR.parse(doc, today=date.fromisoformat(doc["generated_at"][:10]))
    b = TR.brief(book, top=3)
    assert b["ok"] and b["month"] == doc["month"] and b["source"]["document"] == "data/taiwan-revenue.json" and b["source"]["page"] == "/taiwan-revenue.html"
    whole = doc["chain"]["all"]
    assert (b["chain"]["yoy"], b["chain"]["companies"]) == (whole["yoy"], whole["companies"]) and b["chain"]["revenue_twd_bn"] == round(whole["revenue"] / 1e6, 2)
    assert b["chain"]["trend"] in ("quickening", "steady", "slowing")
    assert [g["role"] for g in b["groups"]] == [g["role"] for g in doc["chain"]["groups"]]
    assert len(b["largest"]) == 3 and b["largest"][0]["revenue"] >= b["largest"][1]["revenue"] >= b["largest"][2]["revenue"]
    assert all("series" not in c for c in b["largest"]), "the long series stays in the reading; an engine carries the newest month"
    assert set(b["us_listed"]) <= {"TSM", "UMC", "ASX"} and "TSM" in b["us_listed"]
    assert TR.company(book, "tsm")["code"] == "2330" and TR.company(book, "2330")["us_listed"] == "TSM" and TR.company(book, "NVDA") is None
    filing = b["being_filed"]
    assert filing["month"] == doc["in_progress"]["month"] and filing["chain_filed"] == doc["in_progress"]["chain_filed"]
    assert all(set(c) == {"name", "code", "role", "yoy", "first_seen"} for c in filing["chain"])
    assert TR.headline(book).startswith("Taiwan's hardware chain billed NT$")


def test_groups_read_together_use_the_whole_months_group_figures():
    doc = taiwan_doc()
    book = TR.parse(doc, today=date.fromisoformat(doc["generated_at"][:10]))
    names = [g["role"] for g in doc["chain"]["groups"]][:2]
    both = TR.roles(book, names)
    parts = [g for g in TR.groups(book) if g["role"] in names]
    now = sum(g["revenue_twd_bn"] for g in parts)
    before = sum(g["revenue_twd_bn"] / (1 + g["yoy"] / 100.0) for g in parts)
    assert both["roles"] == names and abs(both["revenue_twd_bn"] - now) < 0.02 and abs(both["yoy"] - 100.0 * (now / before - 1)) < 0.02
    assert both["month"] == doc["month"] and both["companies"] == sum(g["companies"] for g in parts)
    one = TR.roles(book, names[:1])
    assert one["yoy"] == parts[0]["yoy"] and one["trend"] == parts[0]["trend"], "one group read alone is that group's own figure"
    assert TR.roles(book, ["No such group"]) is None and TR.roles(book, []) is None
    assert [TR.trend({"quickening": q}) for q in (9.4, 2.0, 1.9, -1.9, -2.0, None)] == ["quickening", "quickening", "steady", "steady", "slowing", None]
    assert TR.bn(586890319) == 586.89 and TR.bn(None) is None


# ---- the engines that took them -------------------------------------------------------------------------------------

def test_only_the_bank_and_its_desk_name_the_tables_keys_and_every_other_reader_goes_through_the_shared_one():
    named = set()
    for path in sorted((ROOT / "aws" / "lambdas").glob("*/source/*.py")):
        text = "\n".join(line for line in path.read_text(encoding="utf-8", errors="replace").splitlines() if "\x40" not in line)
        if "borrow-bank/" in text:
            named.add(path.parts[-3])
    assert named == {"justhodl-borrow-bank", "justhodl-borrow-desk"}, named
    for engine in BORROW_ENGINES:
        text = src(engine)
        assert re.search(r"\bimport borrow_read\b", text), engine
        assert ".excerpt(" in text, "%s publishes through the reader's excerpt, which refuses the table" % engine
        assert "borrow_read = None" in text or "BR = None" in text, "%s runs without the reader" % engine


def test_the_factor_book_and_the_public_warehouse_do_not_take_the_borrow_table():
    for engine in ("justhodl-bank-factors", "justhodl-bank-histories"):
        folder = ROOT / "aws" / "lambdas" / engine / "source"
        if folder.exists():
            assert all("borrow_read" not in p.read_text(encoding="utf-8", errors="replace") for p in folder.glob("*.py")), engine


def test_the_short_book_puts_the_cost_of_the_short_beside_each_row_and_changes_no_grade():
    text = src("justhodl-short-book")
    book = BR.parse(table(), today=DAY)

    class Reader:
        def __getattr__(self, name):
            return getattr(BR, name)

        def load(self, client, bucket):
            return book
    fn = function("justhodl-short-book", "borrow_context", {"borrow_read": Reader(), "s3": None, "S3_BUCKET": "b"})
    rows = [{"ticker": "DEAR", "score": 45, "lenses": ["a", "b"]}, {"ticker": "GME", "score": 40, "lenses": ["a", "b"]}, {"ticker": "NOPE", "score": 35, "lenses": ["a", "b"]}]
    note = fn(rows)
    assert note["ok"] and (note["matched"], note["of"], note["dear"], note["scarce"]) == (2, 3, ["DEAR"], ["DEAR"])
    assert rows[0]["borrow"] == {"fee_pct": 64.0, "level": "50 to 100%", "shares_on_offer": 800, "more_than_shown": False, "fee_change_5_sessions": 22.0,
                                 "carry_1m_pct": 5.26, "carry_3m_pct": 15.956, "dear": True, "scarce": True}
    assert rows[1]["borrow"]["carry_3m_pct"] == 0.456 and "dear" not in rows[1]["borrow"] and "borrow" not in rows[2]
    assert [(r["ticker"], r["score"]) for r in rows] == [("DEAR", 45), ("GME", 40), ("NOPE", 35)], "order and scores as they were"
    assert "do not use it" in note["use"] and "rows" not in note
    quiet = function("justhodl-short-book", "borrow_context", {"borrow_read": None, "s3": None, "S3_BUCKET": "b"})([{"ticker": "GME"}])
    assert quiet == {"ok": False, "why": "the reader is not in this build"}
    # the reading is taken after the book is cut to its twenty rows, and the grade's confidence is written as it was
    assert text.index("rows = rows[:20]") < text.index("borrow_note = borrow_context(rows)") < text.index('tbl = ddb.Table("justhodl-signals")')
    assert 'confidence=min(0.85, (0.45 + r["score"] / 250.0)' in text and '"borrow_context": borrow_note,' in text
    assert re.search(r'^VERSION = "1\.2\.0"$', text, re.M)


def test_the_ai_stack_carries_taiwans_monthly_sales_beside_its_layers_and_no_composite_uses_them():
    text = src("justhodl-ai-infra-stack")
    doc = taiwan_doc()
    book = TR.parse(doc, today=date.fromisoformat(doc["generated_at"][:10]))
    roles = ast.literal_eval(re.search(r"^TAIWAN_ROLES = (\{.*?^\})", text, re.M | re.S).group(1))
    layers = [m.group(1) for m in re.finditer(r'^    \("([a-z_]+)", "', text, re.M)]
    assert set(roles) <= set(layers), "every layer named is a layer of the stack"
    chain = src("justhodl-taiwan-revenue", "tw_chain.py")
    known = ast.literal_eval(re.search(r"^ROLES = (\[.*?\])", chain, re.M | re.S).group(1))
    used = [r for names, _ in roles.values() for r in names]
    assert set(used) <= set(known) and len(used) == len(set(used)), "each group is the bank's own name and reads on one layer"

    class Reader:
        def __getattr__(self, name):
            return getattr(TR, name)

        def load(self, client, bucket):
            return book
    fn = function("justhodl-ai-infra-stack", "taiwan_layer", {"taiwan_read": Reader(), "TAIWAN_ROLES": roles, "s3": None, "S3_BUCKET": "b"})
    stack = [{"layer": "foundry", "names": []}, {"layer": "optical", "names": []}, {"layer": "silicon", "names": []}]
    names = [{"symbol": "TSM", "composite": 12.5}, {"symbol": "NVDA", "composite": 99.0}]
    block = fn(stack, names)
    assert block["ok"] and block["month"] == doc["month"] and block["headline"] and "do not use it" in block["use"]
    assert "taiwan_sales" in stack[0] and stack[0]["taiwan_sales"]["relation"].startswith("the same business") and "taiwan_sales" not in stack[1]
    assert block["layers_with_a_reading"] == [s["layer"] for s in stack if "taiwan_sales" in s]
    assert set(names[0]["taiwan_monthly_sales"]) == {"month", "revenue_twd_bn", "yoy", "mom", "yoy_3m", "quickening", "record"} and "taiwan_monthly_sales" not in names[1]
    assert [n["composite"] for n in names] == [12.5, 99.0]
    gone = function("justhodl-ai-infra-stack", "taiwan_layer", {"taiwan_read": None, "TAIWAN_ROLES": roles, "s3": None, "S3_BUCKET": "b"})(stack, names)
    assert gone == {"ok": False, "why": "the reader is not in this build"}
    assert "comp = round(mom + len(sig) * 9 + (15 if bn else 0) + (12 if rv else 0) + cb, 1)" in text, "the composite is written as it was"
    assert text.index("taiwan = taiwan_layer(stack, all_names)") < text.index('"taiwan_chain": taiwan,')


def test_apac_flows_carries_the_company_sales_beside_its_flow_signal():
    text = src("justhodl-apac-flows")
    assert 'doc["taiwan_company_sales"] = taiwan_read.brief(tw_book)' in text and '"tw_monthly_sales": tw_sales,' in text
    assert text.index('doc["taiwan_fundamentals"] = {"error"') < text.index("import taiwan_read"), "added beside the export-orders block, which is as it was"
    assert '"version": "1.2.2"' in text          # 1.2.1: the Taiwan export-orders block says how old it is (2026-12-07); 1.2.2: Hong Kong in millions, no weekend copies of Friday (2026-12-23)
    assert '"months_behind": eo.get("months_behind"), "stale": bool(tm.get("stale") or eo.get("stale") or sc.get("stale")),' in text
    bridges = ast.literal_eval(re.search(r"^BRIDGES = (\[.*?^\])", text, re.M | re.S).group(1))
    chain = src("justhodl-taiwan-revenue", "tw_chain.py")
    for b in bridges:
        for code in b["tw_codes"]:
            assert '("%s", ' % code in chain, "bridge company %s is one the Taiwan bank reads by name" % code


def test_the_catalyst_calendar_reads_the_kept_reading_for_its_taiwan_dates():
    text = src("justhodl-catalyst-calendar")
    assert '"taiwan_sales": ("data/taiwan-revenue.json", 96),' in text
    assert '"taiwan_sales": ("TAIWAN_SALES", lambda d: CS.taiwan_sales_events(d, today, WINDOW_DAYS)),' in text
    sources = src("justhodl-catalyst-calendar", "catalyst_sources.py")
    assert "def taiwan_sales_events(doc, today, window_days, back_days=45):" in sources and "urllib" not in sources.split("def taiwan_sales_events")[1].split("\ndef ")[0]
    page = "\n".join(line for line in (ROOT / "catalyst-calendar.html").read_text(encoding="utf-8").splitlines() if "\x40" not in line)
    assert "TAIWAN_SALES: 'Taiwan sales'" in page and ".type-TAIWAN_SALES" in page
