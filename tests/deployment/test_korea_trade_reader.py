"""The shared reader of the Korea trade reading, the bank behind it and the engine that took it (2026-12-07).

The owner, 2026-12-07: "Korea chip pair: on the same boom-stage table, this pair has no sales reading and no stage. I
have not looked into why. Do this".

justhodl-korea-trade banks the monthly exports release of Korea's trade ministry and publishes data/korea-trade.json.
aws/shared/korea_trade_read.py is the one reader of it. Boom stage's Korea chip pair takes its value leg from it.
These are source-level and arithmetic facts; each engine's own tests hold its handler.
"""
import gzip
import json
import re
import sys
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SHARED = ROOT / "aws" / "shared"
BANK = ROOT / "aws" / "lambdas" / "justhodl-korea-trade"
for path in (SHARED, BANK / "source"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))
import korea_trade_read as R  # noqa: E402
import korea_release  # noqa: E402
import korea_trade  # noqa: E402

TODAY = date(2026, 12, 7)
LINES = json.loads(gzip.decompress((BANK / "tests" / "fixtures" / "release-lines.json.gz").read_bytes()))["lines"]


def reading(made="2026-12-07T03:20:00Z"):
    rel = json.loads(json.dumps(korea_release.read(LINES["2026-11 page"], "2026-11")))
    rel.update(article="172476", title="2026년 11월 수출입 동향", registered="2026-12-01", read_from="the release's page")
    return korea_trade.build({"2026-11": rel}, TODAY, made)


class Bucket:
    def __init__(self, body=None, fail=None):
        self.body, self.fail, self.keys = body, fail, []

    def get_object(self, Bucket, Key):
        self.keys.append(Key)
        if self.fail:
            raise self.fail
        import io
        return {"Body": io.BytesIO(self.body)}


def src(engine, name="lambda_function.py"):
    return (ROOT / "aws" / "lambdas" / engine / "source" / name).read_text(encoding="utf-8")


def test_the_reader_gives_the_chips_figure_its_month_and_its_ages():
    book = R.parse(reading(), today=TODAY)
    assert (book["ok"], book["month"], book["months_behind"], book["stale"], book["age_days"]) == (True, "2026-11", 1, False, 0)
    chips = R.chips(book)
    assert (chips["usd_bn"], chips["yoy_pct"], chips["share_pct"], chips["share_year_ago_pct"], chips["exact"], chips["exports_less_chips_yoy_pct"]) == (62.98, 264.9, 51.78, 28.41, True, 34.85)
    assert R.exports(book) == {"month": "2026-11", "usd_bn": 121.64, "yoy_pct": 100.2, "trend": None}
    assert R.memory_prices(book)["dram"] == {"label": "DDR5 16Gb", "month": "2026-11", "usd": 51.0, "usd_first": 45.0, "month_first": "2026-07"}
    brief = R.brief(book)
    assert brief["ok"] and brief["chips"] == chips and brief["balance_usd_bn"] == 48.61 and brief["source"]["page"] == "/korea-trade.html"
    assert "공공누리 1유형" in brief["source"]["licence"] and brief["source"]["release"].endswith("/172476/view")
    assert R.headline(book) == "Korea exported $121.6bn in 2026-11, +100.2% on the year; semiconductors $63.0bn, +264.9%, 51.8% of the total"


def test_a_reading_that_is_old_foreign_broken_or_not_ok_is_not_used_and_says_why():
    doc = reading()
    old = R.parse(reading("2026-11-20T03:20:00Z"), today=TODAY)
    assert old["ok"] is False and "not used" in old["why"]
    assert R.parse(dict(doc, generated_at=(TODAY + timedelta(days=3)).isoformat()), today=TODAY)["ok"] is False
    assert R.parse(dict(doc, schema="china-money.v1"), today=TODAY) == {"ok": False, "why": "the document is not the Korea trade reading"}
    assert R.parse(b"{not json", today=TODAY)["ok"] is False
    assert R.parse(dict(doc, ok=False, why="no monthly release has been read"), today=TODAY) == {"ok": False, "why": "no monthly release has been read"}
    for book in (old, {}, None):
        assert R.chips(book) == {} and R.exports(book) == {} and R.memory_prices(book) == {} and R.brief(book)["ok"] is False
        assert R.headline(book).startswith("Korea's trade: ")
    stale = R.parse(korea_trade.build({"2026-07": korea_release.read(LINES["2026-11 page"], "2026-11")}, TODAY, "2026-12-07T03:20:00Z"), today=TODAY)
    assert stale["ok"] and stale["stale"] and stale["months_behind"] == 5                    # an old month is told as old; the engine decides


def test_the_reader_asks_no_provider_and_load_never_raises():
    text = (SHARED / "korea_trade_read.py").read_text(encoding="utf-8")
    assert not re.search(r"urllib|requests|http\.client|socket|put_object|delete_object", text)
    bucket = Bucket(json.dumps(reading()).encode())
    assert R.load(bucket, today=TODAY)["ok"] and bucket.keys == ["data/korea-trade.json"]
    assert R.load(Bucket(fail=RuntimeError("AccessDenied")), today=TODAY) == {"ok": False, "why": "the Korea trade reading was not there: RuntimeError"}


def test_only_the_bank_writes_the_reading_and_engines_go_through_the_reader():
    keepers, namers, readers = [], [], []
    for path in sorted((ROOT / "aws" / "lambdas").glob("*/source/*.py")):
        text = path.read_text(encoding="utf-8", errors="replace")
        engine = path.parts[-3]
        if "korea-trade-bank/" in text or "data/warm/korea-trade/" in text:
            keepers.append(engine)
        if "data/korea-trade.json" in text:
            namers.append(engine)
        if re.search(r"(?m)^\s*import korea_trade_read\b", text):
            readers.append(engine)
    assert sorted(set(keepers)) == ["justhodl-korea-trade"]                                  # the bank's own folders are the bank's
    assert sorted(set(readers)) == ["justhodl-boom-stage", "justhodl-provider-series", "justhodl-wsts-chip-sales"]   # the WSTS bank (2026-12-11) reads Korea chips into its chip cycle reading; the data library (2026-12-13) lists the published reading's series
    assert set(namers) <= {"justhodl-korea-trade"} | set(readers)                            # a reader may name the document in its source label; it reads it through the reader
    boom = src("justhodl-boom-stage")
    assert boom.count("data/korea-trade.json") == 1 and '"source": "data/korea-trade.json (' in boom
    bank = src("justhodl-korea-trade")
    assert 'ORIGINAL = "korea-trade-bank/original/"' in bank and 'DOCUMENT = "data/korea-trade.json"' in bank     # the releases as served stay outside the published folder
    cfg = json.loads((BANK / "config.json").read_text(encoding="utf-8"))
    assert cfg["eventbridge_scheduler"]["cron"] == "cron(20 3 * * ? *)" and cfg["timeout"] == 900                  # once a day


def test_boom_stage_takes_the_korea_pairs_value_leg_from_the_bank_first():
    text = src("justhodl-boom-stage")
    assert 'VERSION = "1.11.0"' in text and "korea_trade_read = None" in text
    pair = text.split("# KR - semiconductors/memory")[1].split("pairs.append({")[0]
    assert pair.index('if isinstance(kr_chips.get("yoy"), (int, float)):') < pair.index('elif flash is None and isinstance(kr_month.get("yoy"), (int, float)):')
    fn = text.split("def _korea_chips(now):")[1].split("\ndef ")[0]
    assert "korea_trade_read.parse(_get(korea_trade_read.DOCUMENT), today=now.date())" in fn and 'if book.get("stale"):' in fn
    assert "urlopen" not in fn and "put_object" not in fn
