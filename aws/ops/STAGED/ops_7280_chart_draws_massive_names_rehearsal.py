#!/usr/bin/env python3
"""ops 7280 - which of Massive's names the chart draws WITH MASSIVE OFF, on the live site. READ ONLY, re-runnable.
The same look as ops 7279, but every request to the chart's proxy carries the proof that the caller holds FMP's key,
and the proxy answers those requests - and only those - without asking Massive. Nobody else's requests change; nothing
is deployed, switched or written. (An answer the proxy keeps at the edge for a rehearsal has a shelf of its own.)"""
from pathlib import Path
import importlib.util
import sys

_spec = importlib.util.spec_from_file_location("ops7279", str(Path(__file__).resolve().parent / "ops_7279_chart_draws_massive_names.py"))
LOOK = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(LOOK)

if __name__ == "__main__":
    sys.exit(LOOK.main(rehearse=True, name="ops_7280_chart_draws_massive_names_rehearsal"))
