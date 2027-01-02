"""ops 8109 - read-only: after 5585ec95 Bitcoin 4h/1h still got one or two whole new frames per 20 s (ops 8108). Find what differs
between the old and the new frame when that happens (bar count, times, which bars, which fields), on BTCUSD 4h and 1h over 75 s each.
"""
import importlib.util
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8098", str(ROOT / "aws/ops/STAGED/ops_8098_timeframe_speed_proof.py"))
NAME = "ops_8109_live_frame_diff"
ARM_JS = """() => { window.__diffs = []; const snap = b => (b || []).map(x => ({t: x.time, o: x.open, h: x.high, l: x.low, c: x.close, v: x.volume}));
  window.__ref = window.lastBars; window.__copy = snap(window.lastBars); window.__inplace = 0; window.__lastC = null;
  clearInterval(window.__dT); window.__dT = setInterval(() => { const b = window.lastBars; if (!b || !b.length) return;
   const c = b[b.length - 1].close; if (b === window.__ref && window.__lastC !== null && c !== window.__lastC) window.__inplace++; window.__lastC = c;
   if (b === window.__ref) { window.__copy = snap(b); return; }
   const o = window.__copy, n = snap(b), d = {at: new Date().toISOString().slice(11, 19), oldN: o.length, newN: n.length,
     oldFirst: o[0] && o[0].t, newFirst: n[0] && n[0].t, oldLast: o.length && o[o.length - 1].t, newLast: n.length && n[n.length - 1].t, diffs: 0, sample: []};
   const m = new Map(o.map(x => [x.t, x])); let onlyNew = 0;
   for (let i = 0; i < n.length; i++) { const a = m.get(n[i].t); if (!a) { onlyNew++; continue; }
     const f = ['o', 'h', 'l', 'c', 'v'].filter(k => a[k] !== n[i][k]); if (f.length) { d.diffs++; if (d.sample.length < 8) d.sample.push({fromEnd: n.length - 1 - i, f: f.map(k => k + ':' + a[k] + '>' + n[i][k]).join(' ')}); } }
   d.onlyNew = onlyNew; d.onlyOld = o.filter(x => !n.some(y => y.t === x.t)).length;
   window.__diffs.push(d); window.__ref = b; window.__copy = n; }, 100); return true; }"""

with report(NAME) as r:
    src = Path(_s.origin).read_text().split("\nwith report(NAME)")[0]
    g = {"__file__": _s.origin}
    exec(compile(src, _s.origin, "exec"), g)
    p, p8040, load_tf, open_chart = g["p"], g["p8040"], g["load_tf"], g["open_chart"]
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        ctx = br.new_context(viewport={"width": 1600, "height": 900})
        page = ctx.new_page()
        r.log("opened: %s" % open_chart(page, "BTCUSD"))
        for tf in ("4h", "1h"):
            r.section("BTCUSD " + tf)
            res = load_tf(page, tf)
            r.log("loaded n=%s first=%s last=%s src=%s" % (res.get("n"), res.get("first"), res.get("last"), res.get("src")))
            page.wait_for_timeout(1000)
            page.evaluate(ARM_JS)
            page.wait_for_timeout(75000)
            out = page.evaluate("() => ({diffs: window.__diffs, inplace: window.__inplace})")
            r.log("price moves kept in place: %s, new frames: %d" % (out.get("inplace"), len(out.get("diffs") or [])))
            for d in out.get("diffs") or []:
                r.log(json.dumps(d))
        ctx.close()
        br.close()
    r.ok("probe done")
