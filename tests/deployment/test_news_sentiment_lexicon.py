"""justhodl-news-sentiment v3 scores headlines with a word list, not a paid AI call."""
from __future__ import annotations

import importlib.util
import json
import sys
import types
from pathlib import Path
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "aws/lambdas/justhodl-news-sentiment/source"


def _tone():
    spec = importlib.util.spec_from_file_location("headline_tone_under_test", SOURCE / "headline_tone.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_news_sentiment_engine_makes_no_ai_call():
    text = (SOURCE / "lambda_function.py").read_text()
    for banned in ("api.anthropic.com", "anthropic_shim", "x-api-key", "claude-haiku"):
        assert banned not in text, banned
    assert "score_headlines" in text


def test_headline_tone_signs():
    tone = _tone()
    assert tone.headline_tone("[2026-12-10] Acme beats estimates, raises guidance")["tone"] > 0
    assert tone.headline_tone("[2026-12-10] Acme shares plunge after fraud probe")["tone"] < 0
    assert tone.headline_tone("[2026-12-10] Acme to present at investor conference")["tone"] == 0
    assert tone.headline_tone("Acme fails to beat estimates")["tone"] < 0
    assert tone.headline_tone("Fed rate cut lifts Acme to record high")["tone"] > 0
    assert 0 < tone.headline_tone("Is Acme set to rally?")["tone"] <= 0.5


def test_score_headlines_shape_and_bounds():
    tone = _tone()
    assert tone.score_headlines([]) is None
    scored = tone.score_headlines([
        "[2026-12-10] Acme beats estimates",
        "[2026-12-10] Acme upgraded to buy at a broker",
        "[2026-12-09] Acme announces dividend date",
    ])
    assert scored["signal"] == "bullish"
    assert -1 <= scored["score"] <= 1
    assert "beats estimates" in scored["reason"]
    assert scored["headlines_scored"] == 3
    named = tone.score_headlines(["Expand Energy to present at conference"], "Expand Energy Corporation", "EXE")
    assert named["score"] == 0 and named["signal"] == "neutral"
    suits = tone.score_headlines([
        "ROSEN Encourages Acme Corp Investors to Secure Counsel Before Important Deadline in Securities Class Action",
        "Kaplan Fox Alerts Investors to a Deadline for a Securities Fraud Class Action Lawsuit Against Acme",
        "Law firm reminds investors of Acme class action deadline",
        "Acme to present at conference",
    ], "Acme Corp", "ACME")
    assert suits["law_firm_notices"] == 3 and suits["headlines_scored"] == 2
    other = tone.score_headlines([
        "Kaplan Fox & Kilsheimer LLP is Investigating Once Upon a Farm, PBC (OFRM) for Possible Securities Law Violations",
        "Kaplan Fox Reminds Investors of Class Action Against Acme Corp (ACME)",
        "Fox ratings climb",
    ], "Fox Corporation", "FOX")
    assert other["law_firm_notices"] == 0 and other["signal"] == "bullish" and other["headlines_scored"] == 1
    assert tone.is_solicitation("Okta shares gain as investors cheer results") is False
    bearish = tone.score_headlines(["Acme misses estimates", "Acme cuts guidance"])
    assert bearish["signal"] == "bearish" and bearish["score"] == -1.0


def test_handler_scores_every_stock_with_headlines():
    s3 = MagicMock()
    screener = {"stocks": [
        {"symbol": "AAA", "name": "Aaa", "newsCount7d": 3},
        {"symbol": "BBB", "name": "Bbb", "newsCount7d": 2},
        {"symbol": "CCC", "name": "Ccc", "newsCount7d": 0},
    ]}
    s3.get_object.return_value = {"Body": MagicMock(read=lambda: json.dumps(screener).encode())}
    boto3 = types.ModuleType("boto3")
    boto3.client = lambda *a, **k: s3
    secret = types.ModuleType("managed_secret")
    secret.managed_secret = lambda *a, **k: "test"
    sys.path.insert(0, str(SOURCE))
    try:
        with patch.dict(sys.modules, {"boto3": boto3, "managed_secret": secret}):
            spec = importlib.util.spec_from_file_location("news_sentiment_under_test", SOURCE / "lambda_function.py")
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            news = {"AAA": ["[2026-12-10] Aaa beats estimates, raises guidance"],
                    "BBB": ["[2026-12-10] Bbb shares plunge on lawsuit"]}
            module.fmp_news = lambda sym: (sym, news.get(sym, []))
            out = module.lambda_handler({"force": True}, None)
    finally:
        sys.path.remove(str(SOURCE))
    body = json.loads(out["body"])
    assert body["stocks_scored"] == 2 and body["bullish"] == 1 and body["bearish"] == 1
    payload = json.loads(s3.put_object.call_args.kwargs["Body"])
    assert payload["model"] == "finance-headline-lexicon-v1"
    assert payload["method"]["uses_ai"] is False
    rows = {r["symbol"]: r for r in payload["sentiment"]}
    assert rows["AAA"]["sentimentSignal"] == "bullish"
    assert rows["BBB"]["sentimentSignal"] == "bearish"
    assert rows["CCC"]["hasNews"] is False and rows["CCC"]["sentimentScore"] == 0.0
