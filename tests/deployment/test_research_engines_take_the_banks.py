"""The four hardened research engines and the two banks of 2026-12-07.

The owner, of the four engines first left alone (Asia leads, boom stage, squeeze pre-trigger, microcap float squeeze):
"First work on this". Each engine takes its bank INSIDE its own evidence rules:

  * microcap float squeeze - one broker's borrow reading beside each request record, as context. The broker's table is a
    closed one: read through the one shared reader, never kept under the engine's public sources, and it establishes
    nothing (borrow_rate, float, short interest, score, call and every eligibility flag stay as they were).
  * squeeze pre-trigger    - the PUBLISHED borrow page's document as a fourth declared input (never the closed table).
  * Asia leads             - the Taiwan companies' filed monthly sales as retained context beside the native packet.
  * boom stage             - the same filed sales stand in for the Taiwan-chips pair only when Asia leads has no print.

The microcap engine's own tests/run_tests.py is held byte for byte by two older records, so its borrow tests live here:
this suite runs before every engine deploy.
"""
import gzip
import hashlib
import json
import runpy
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SHARED = ROOT / "aws" / "shared"
if str(SHARED) not in sys.path:
    sys.path.insert(0, str(SHARED))
import borrow_read  # noqa: E402

MICRO = ROOT / "aws" / "lambdas" / "justhodl-microcap-float-squeeze"
DOCUMENT = "data/microcap-float-squeeze.json"
WITHHELD = ("float_shares", "short_interest_shares", "days_to_cover", "borrow_rate", "score", "call")
FLAGS = ("calls_eligible", "sizing_eligible", "execution_eligible", "independent_evidence_eligible")
_HARNESS = {}


def harness():
    if not _HARNESS:
        _HARNESS.update(runpy.run_path(str(MICRO / "tests" / "run_tests.py"), run_name="microcap_harness"))
    return _HARNESS


def table(days_old=0, rows=None, raw=None):
    day = (datetime.now(timezone.utc).date() - timedelta(days=days_old)).isoformat()
    rows = rows if rows is not None else {"TEST": [61.5, -57.2, 4200, 0, 3.5, 12.25, -40.0, 9], "ELSE": [0.25, 4.1, 10000000, 1, 0.0, 0.0, 0.0, 9]}
    doc = {"schema": "borrow-latest.v1", "day": day, "sessions_held": 9, "us": {"file_time_new_york": day + " 09:30", "fee_median": 1.22}, "rows": rows}
    return gzip.compress(raw if raw is not None else json.dumps(doc).encode())


def run(memory=None, **extra):
    h = harness()
    return h["publication"](memory or h["Memory"](), **extra)


def with_table(**kw):
    m = harness()["Memory"]()
    m.data[borrow_read.LATEST] = table(**kw)
    return m


def test_microcap_carries_the_borrow_reading_beside_each_record_and_establishes_nothing():
    m, p = run(with_table(), borrow_read=borrow_read)
    ctx = p["borrow_context"]
    assert ctx["status"] == "read" and ctx["reason"] is None
    assert ctx["requested_tickers"] == 2 and ctx["tickers_with_reading"] == 1
    assert (ctx["tickers_dear"], ctx["tickers_very_dear"], ctx["tickers_scarce"]) == (1, 1, 1)
    assert ctx["research_status"] == "descriptive_single_broker_context"
    assert ctx["original_retained_under_public_sources"] is False and ctx["borrow_rate_established"] is False
    assert all(ctx[f] is False for f in FLAGS)
    assert ctx["source"]["bank"] == "justhodl-borrow-bank" and ctx["source"]["tickers_shown"] == 1 and ctx["source"]["rule"] == borrow_read.RULE
    seen = {}
    for row in p["request_records"]:
        assert all(row[k] is None for k in WITHHELD), "the borrow context fills no withheld field"
        assert row["sizing_eligible"] is False and row["calls_eligible"] is False and row["execution_eligible"] is False
        seen.setdefault(row["ticker"], []).append(row["borrow_context"])
    assert set(seen) == {"TEST", "NEXT"} and len(seen["TEST"]) == 2, "a repeated universe member repeats its reading"
    for reading in seen["TEST"]:
        assert reading["status"] == "reading" and reading["fee"] == 61.5 and reading["available"] == 4200 and reading["capped"] is False
        assert reading["fee_band"] == "50 to 100%" and reading["dear"] is True and reading["very_dear"] is True and reading["scarce"] is True
        assert set(borrow_read.FIELDS) <= set(reading) and reading["as_of"] == ctx["source"]["day"]
    assert seen["NEXT"] == [{"status": "not_in_the_brokers_file", "as_of": ctx["source"]["day"]}], "no reading is not a cheap borrow"
    assert p["version"] == "1.2.0" and p["call"] is None and p["all_qualifying"] == [] and p["private_state_read_or_written"] is False
    assert p["source_files"]["borrow_read.py"]["sha256"] == hashlib.sha256((SHARED / "borrow_read.py").read_bytes()).hexdigest()


def test_microcap_reads_the_closed_table_once_through_the_reader_and_keeps_none_of_it():
    m, p = run(with_table(), borrow_read=borrow_read)
    assert m.reads.count(borrow_read.LATEST) == 1
    assert all(k.startswith("data/microcap-float-squeeze") or k in ("data/universe.json", borrow_read.LATEST) for k in m.reads)
    assert all(k.startswith("data/microcap-float-squeeze") for k in m.writes), "nothing is written outside the engine's own folder"
    kept = [k for k in m.data if "/sources/" in k or "/history/" in k]
    assert kept and not any(m.data[k] == m.data[borrow_read.LATEST] or m.data[k][:2] == b"\x1f\x8b" for k in kept), "the table is not kept under the public sources"
    assert "ELSE" not in json.dumps(p), "only the requested tickers' readings leave the table"


def test_microcap_goes_on_without_the_table_and_says_why():
    h = harness()
    cases = [("no reader in the bundle", h["Memory"](), {}, "shared_reader_not_bundled"),
             ("the table is not there", h["Memory"](), {"borrow_read": borrow_read}, "table_absent_unreadable_or_stale"),
             ("the table is old", with_table(days_old=borrow_read.STALE_DAYS + 1), {"borrow_read": borrow_read}, "table_absent_unreadable_or_stale"),
             ("the table is not the bank's document", with_table(raw=b'{"rows": []}'), {"borrow_read": borrow_read}, "table_absent_unreadable_or_stale")]
    for what, memory, extra, reason in cases:
        m, p = run(memory, **extra)
        ctx = p["borrow_context"]
        assert ctx["status"] == "unavailable" and ctx["reason"] == reason, what
        assert ctx["tickers_with_reading"] == 0 and all(row["borrow_context"] is None for row in p["request_records"]), what
        assert len(p["request_records"]) == 3 and p["n_price_records"] == 285, what + ": the research packet is whole all the same"

    class Refusing:
        FIELDS = borrow_read.FIELDS
        load = staticmethod(lambda *a, **k: {"ok": True, "rows": {}, "day": "2026-12-04"})
        source = staticmethod(borrow_read.source)

        excerpt = staticmethod(lambda book, symbols, most=None: (_ for _ in ()).throw(ValueError("more than an excerpt")))
    m, p = run(h["Memory"](), borrow_read=Refusing)
    assert p["borrow_context"]["status"] == "unavailable" and p["borrow_context"]["reason"] == "reader_refused_ValueError"
    assert all(row["borrow_context"] is None for row in p["request_records"])


def test_microcap_never_lets_a_broken_number_into_its_strict_document():
    rows = {"TEST": [float("nan"), float("inf"), 4200, 0, None, "12", 1e400, 9]}
    raw = json.dumps({"schema": "borrow-latest.v1", "day": datetime.now(timezone.utc).date().isoformat(), "rows": rows}).encode()
    assert b"NaN" in raw and b"Infinity" in raw
    m, p = run(with_table(raw=raw), borrow_read=borrow_read)          # run() reads the document back through the engine's strict reader
    reading = p["request_records"][0]["borrow_context"]
    assert reading["status"] == "reading" and reading["fee"] is None and reading["rebate"] is None and reading["available"] == 4200
    assert reading["fee_1d"] is None and reading["fee_5d"] is None and reading["available_5d_pct"] is None and reading["fee_band"] is None
    assert reading["dear"] is False and p["borrow_context"]["tickers_dear"] == 0


def test_microcap_methods_are_as_they_were_and_the_engine_names_no_key_of_the_closed_bank():
    source = (MICRO / "source" / "lambda_function.py").read_text(encoding="utf-8")
    observations = (MICRO / "source" / "float_observations.py").read_text(encoding="utf-8")
    assert "borrow-bank" not in source and "borrow-bank" not in observations, "only the reader knows where the table lives"
    assert "'borrow_rate':None" in observations and "borrow" not in observations.replace("'borrow_rate':None", ""), "dossier() is untouched"
    assert source.count("_float_borrow(") == 2 and "borrow=_float_borrow(records,checked.date())" in source
    assert source.count("sources.capture(") == source.split("def _float_borrow")[0].count("sources.capture(") + source.split("def lambda_handler")[1].count("sources.capture("), \
        "the borrow step captures nothing into the public sources"
    delta = json.loads((ROOT / "tests/fixtures/short-interest-ticker-projection/microcap-approved-source-delta.json").read_bytes())
    assert delta["current_source_sha256"] == hashlib.sha256(source.encode("utf-8")).hexdigest() and len(delta["edits"]) == 11


def test_squeeze_pretrigger_reads_the_published_borrow_page_never_the_closed_table():
    model = (ROOT / "aws/lambdas/justhodl-squeeze-pretrigger/source/squeeze_research_model.py").read_text(encoding="utf-8")
    handler = (ROOT / "aws/lambdas/justhodl-squeeze-pretrigger/source/lambda_function.py").read_text(encoding="utf-8")
    assert "'borrow':'data/borrow-desk.json'" in model and "borrow-bank" not in model and "borrow_read" not in model
    assert "borrow-bank" not in handler and "borrow_read" not in handler
    assert "def borrow_context(packet):" in model and "'borrow_context':borrow" in model
    record = json.loads((ROOT / "tests/fixtures/squeeze-research/preservation.json").read_text(encoding="utf-8"))
    later = {path: len(item.get("later_edits", [])) for path, item in record["files"].items() if item.get("later_edits")}
    pages = later.pop("squeeze.html")                                # the page itself also took the site's own December edits, each kept as one step
    assert pages == 10 and len(later) == 5 and set(later.values()) == {1}, "each later change to a recorded file is recorded once, exactly"
    assert record["files"]["aws/lambdas/justhodl-squeeze-pretrigger/config.json"]["schedule_changes"] == [["cron(30 23 * * ? *)", "cron(32 23 * * ? *)"]]


def test_asia_leads_and_boom_stage_take_the_filed_taiwan_sales_through_the_shared_reader():
    store = "\n".join(line for line in (ROOT / "aws/lambdas/justhodl-asia-leads/source/asia_store.py").read_text(encoding="utf-8").splitlines() if "\x40" not in line)
    assert "import taiwan_read" in store and "CONTEXT=('data/taiwan-revenue.json',)" in store and "'taiwan_read.py'" in store
    assert "out['taiwan_company_sales']=company_sales(context,at)" in store and "research_status='descriptive_company_filings_context'" in store
    assert "if not isinstance(held,dict) or set(held)!=set(CONTEXT):raise EvidenceError('Exact declared context reads required')" in store, "a replay asks for the same kept context"
    boom = (ROOT / "aws/lambdas/justhodl-boom-stage/source/lambda_function.py").read_text(encoding="utf-8")
    assert "taiwan_read.parse(" in boom and "def _taiwan_sales(now):" in boom and 'TAIWAN_SEMIS = ("Foundry", "Chip design", "Memory", "Packaging and test")' in boom
    assert "urllib" not in boom.split("def _taiwan_sales(now):")[1].split("\ndef ")[0], "the engine reads the kept reading; the bank is the one that asks the exchange"
