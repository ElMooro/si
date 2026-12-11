"""WSTS's figures never reach an online AI service (2026-12-11).

Khalid, 2026-12-11: "Go ahead and implement the wsts now that we received a reply and check if it works". WSTS's
condition (Tobias Proettel, WSTS, 2026-12-11): its figures may be used with AI only through a non-commercial AI tool
running entirely on the owner's own machine; they may not be sent to or processed by any online AI service, including
online versions of AI tools.

justhodl-wsts-chip-sales publishes data/wsts-chip-sales.json. These checks fail a deploy if any engine that can call an
AI service names that document (or WSTS's bank), if the AI feed router stops filtering through no_online_ai, or if
the page grows an AI panel. Source-level facts; the engine's own tests hold its handler.
"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SHARED = ROOT / "aws" / "shared"
LAMBDAS = ROOT / "aws" / "lambdas"
if str(SHARED) not in sys.path:
    sys.path.insert(0, str(SHARED))
import no_online_ai  # noqa: E402

AI = re.compile(r"llm_router|xai_voice|anthropic_shim|claude_compat|bedrock|invoke_endpoint|api\.openai\.com|api\.anthropic\.com|api\.x\.ai|"
                r"generativelanguage\.googleapis|api\.groq\.com|open\.bigmodel|z\.ai/|import openai|import anthropic")
WSTS = re.compile(r"wsts", re.I)
BANK = "justhodl-wsts-chip-sales"


def sources(fn):
    return [p for p in (LAMBDAS / fn / "source").rglob("*") if p.is_file() and p.suffix in (".py", ".json", ".txt", ".md")]


def test_the_list_refuses_wsts():
    assert not no_online_ai.allowed("data/wsts-chip-sales.json")
    assert not no_online_ai.allowed("/data/wsts-chip-sales.json")
    assert not no_online_ai.allowed("wsts-bank/_state.json")
    assert no_online_ai.allowed("data/korea-trade.json")


def test_no_engine_with_an_ai_path_names_wsts():
    offenders = []
    for d in sorted(LAMBDAS.iterdir()):
        if not d.is_dir() or d.name == BANK or not (d / "source").is_dir():
            continue
        files = sources(d.name)
        texts = {p: p.read_text(encoding="utf-8", errors="replace") for p in files}
        if not any(AI.search(t) for t in texts.values()):
            continue
        for p, t in texts.items():
            if WSTS.search(t):
                offenders.append(str(p.relative_to(ROOT)))
    assert not offenders, "an engine that can call an AI service names WSTS's figures: %s" % offenders


def test_the_bank_itself_has_no_ai_path():
    for p in sources(BANK):
        assert not AI.search(p.read_text(encoding="utf-8")), p


def test_the_ai_feed_router_filters_through_no_online_ai():
    text = (LAMBDAS / "justhodl-ask-desk" / "source" / "lambda_function.py").read_text(encoding="utf-8")
    assert "import no_online_ai" in text and "no_online_ai.allowed(k)" in text


def test_the_page_explainer_policy_leaves_wsts_out():
    policy = json.loads((LAMBDAS / "justhodl-page-ai" / "source" / "page-explanation-sources.json").read_text(encoding="utf-8"))
    assert not WSTS.search(json.dumps(policy))


def test_the_page_has_no_ai_panel():
    page = (ROOT / "wsts-chip-sales.html").read_text(encoding="utf-8")
    assert not re.search(r"<script[^>]+jh-page-ai", page)
    assert "World Semiconductor Trade Statistics (WSTS)" in page and "https://www.wsts.org/67/Historical-Billings-Report" in page
    assert not WSTS.search((ROOT / "jh-page-ai.js").read_text(encoding="utf-8"))


def test_boom_stage_does_not_take_wsts():
    """boom-stage is read by AI-path engines, so WSTS's figures stay out of it; the chip cycle reading is WSTS's own."""
    for p in sources("justhodl-boom-stage"):
        assert not WSTS.search(p.read_text(encoding="utf-8")), p
