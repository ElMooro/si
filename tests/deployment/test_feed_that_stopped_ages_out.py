"""A feed that stopped in July is not December's reading, whatever its rows call themselves."""
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "aws/shared"))
from indicator_age import aged  # noqa: E402

NOW = date(2026, 12, 22)


def test_july_figures_are_gone_in_december():
    assert aged("USUR", "te:Unemployment Rate", "2026-07-31", NOW)[0]
    assert aged("USCJC", "te:Continuing Jobless Claims", "2026-07-18", NOW)[0]
    assert aged("USGDPQQ", "te:GDP Growth Rate", "2026-06-30", NOW)[0]


def test_what_is_still_the_newest_stays():
    assert not aged("USMINW", "te:Minimum Wages", "2025-12-31", NOW)[0]
    assert not aged("USUR", "te:Unemployment Rate", "2026-11-30", NOW)[0]
    assert not aged("USGDPQQ", "te:GDP Growth Rate", "2026-09-30", NOW)[0]
    assert not aged("DEUR", "wb:2025", "wb:2025", NOW)[0]
