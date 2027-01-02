#!/usr/bin/env python3
"""ops 7145 - the chart's proxy REHEARSED with Massive off, on the live site. READ-ONLY, re-runnable.
The same look as ops 7142 (the Worker's routes asked directly, then a real browser on chart.html changing the timeframe),
but every request to the Worker carries the proof that the caller holds FMP's key, and the Worker answers those requests
- and only those - without asking Massive.  Nobody else's requests change; nothing is deployed, switched or written.
(An answer the Worker caches at the edge for a minute or five may be served to another visitor of the same chart in
that time: it is FMP's data for the same request.)"""
from pathlib import Path
import importlib.util

_spec = importlib.util.spec_from_file_location("ops7142", str(Path(__file__).resolve().parent / "ops_7142_chart_proxy_live_look.py"))
LOOK = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(LOOK)

if __name__ == "__main__":
    LOOK.main(rehearse=True, name="ops_7145_chart_proxy_rehearsal")
