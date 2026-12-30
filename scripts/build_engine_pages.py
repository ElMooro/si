#!/usr/bin/env python3
"""Build jh-engine-pages.js: for every engine page, the documents its engines write and how many of their field
names the page's own code never mentions. jh-engine-data.js (1.2.0+) reads it and adds an "Engine data" section
under the page's own views, so nothing an engine writes is out of reach on its page.

Khalid 2026-12-11: "check all data generated be engine is viewable and available in engine feont page bcs a lot of
it isnt". Sources: config/page-data-contracts.json (which engines a page is the front page of, and their public
outputs) and the live documents in the public bucket (field names). Re-run after engines change their outputs:

    python3 scripts/build_engine_pages.py [--cache DIR] [--report PATH]

A field counts as shown when its name appears anywhere in the page's HTML or the same-site scripts it loads; that is
generous to the page (a name used for something else still counts), so the hidden counts are a floor.
"""
import argparse, gzip, json, re, sys, urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts'))
from page_sources import HTML, local_asset  # noqa: E402

BUCKET = 'https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com/'
MAX_READ = 64 * 1024 * 1024
# pages that are themselves data browsers or apps the section does not belong on
# khalid.html / khalidrisk.html: his directive of 2026-09-04 leaves the Khalid engine and page to another builder
SKIP_ROUTES = {'khalid.html', 'khalidrisk.html', 'index.html', 'chart.html', 'chart-pro.html', 'workspace.html', 'engines-data.html', 'engine-data.html', 'engine.html', 'engines.html'}
# documents the contracts still list but no engine writes any more: frozen caches of retired providers
# (Quiver lobbying replaced by lda.gov in justhodl-lobbying-intel 2.0.0 on 2026-12-12; Quiver congress replaced by
# justhodl-congress-direct, ops 4268). Both last changed in June 2026 and would show months-old values as engine data.
RETIRED_DOCS = {'data/quiver-lobbying-cache.json', 'data/quiver-congress-cache.json'}
IDENT = re.compile(r'[A-Za-z_$][A-Za-z0-9_$]*')
FIELD = re.compile(r'^[a-z][A-Za-z0-9_]*$')
SRC = re.compile(r'''(?:import\s[^;]*?from\s*|import\(\s*|src\s*=\s*)["']([^"']+\.js[^"']*)["']''')


def page_code(route):
    page = (ROOT / route).resolve()
    text = page.read_text(encoding='utf-8', errors='replace')
    h = HTML(); h.feed(text)
    codes, seen, pending = [text], set(), [(page, u) for u in h.scripts]
    while pending:
        parent, url = pending.pop()
        a = local_asset(ROOT, parent, url)
        if not a or a in seen or a.name in ('jh-engine-pages.js', 'jh-engine-data.js', 'jh-data-inspector.js'):
            continue
        seen.add(a)
        t = a.read_text(encoding='utf-8', errors='replace'); codes.append(t)
        pending.extend((a, m.group(1)) for m in SRC.finditer(t))
    return '\n'.join(codes)


def fetch(key, cache):
    f = cache / key.replace('/', '__')
    if f.exists():
        return f
    try:
        r = urllib.request.urlopen(urllib.request.Request(BUCKET + key, headers={'User-Agent': 'justhodl-engine-pages/1.0'}), timeout=90)
        n = int(r.headers.get('Content-Length') or 0)
        f.write_bytes(b'__BIG__%d' % n if n > MAX_READ else r.read())
    except urllib.error.HTTPError as e:
        f.write_bytes(b'__HTTP__%d' % e.code)
    except Exception:
        return None
    return f


def names(v, out, depth=0):
    if depth > 12:
        return
    if isinstance(v, dict):
        keys = list(v)
        is_map = len(keys) > 40 or (keys and sum(1 for k in keys if FIELD.match(k)) < 0.5 * len(keys))
        for k, x in v.items():
            if not is_map and FIELD.match(k) and len(k) > 1:
                out.add(k)
            names(x, out, depth + 1)
    elif isinstance(v, list):
        for x in v[:200]:
            names(x, out, depth + 1)


def read(key, cache):
    f = fetch(key, cache)
    if f is None:
        return {'error': 'not fetched'}
    b = f.read_bytes()
    if b.startswith(b'__HTTP__'):
        return {'error': 'http ' + b[8:].decode()}
    if b.startswith(b'__BIG__'):
        return {'fields': [], 'kb': int(b[7:]) // 1024, 'big': True}
    kb = len(b) // 1024
    if b[:2] == b'\x1f\x8b':
        try:
            b = gzip.decompress(b)
        except Exception:
            return {'error': 'bad gzip'}
    try:
        d = json.loads(b)
    except Exception:
        return {'error': 'not json'}
    s = set(); names(d, s)
    return {'fields': sorted(s), 'kb': max(1, kb)}


def build(cache):
    contracts = json.loads((ROOT / 'config/page-data-contracts.json').read_text())
    outputs = {e: [o['key'] for o in d['outputs'] if o['access'] == 'public' and re.search(r'\.json(\.gz)?$', o['key'])
                   and '{' not in o['key'] and '*' not in o['key'] and o['key'] not in RETIRED_DOCS] for e, d in contracts['engines'].items()}
    routes = []
    for route, p in sorted(contracts['pages'].items()):
        if p['page_role'] != 'ENGINE_PAGE' or not p['primary_producers'] or route in SKIP_ROUTES or not (ROOT / route).exists():
            continue
        routes.append((route, p['primary_producers']))
    # documents a page reads that the contracts do not list among its engines' outputs (config/engine-pages-extra.json)
    extra_cfg = ROOT / 'config/engine-pages-extra.json'
    extra = json.loads(extra_cfg.read_text())['pages'] if extra_cfg.exists() else {}
    for route in sorted(extra):
        if route not in {r for r, _ in routes} and route not in SKIP_ROUTES and (ROOT / route).exists():
            routes.append((route, []))
    for route, rows_ in extra.items():
        for k, e in rows_:
            outputs.setdefault('extra:' + route + ':' + e, []).append(k)
    routes = [(r, list(es) + sorted(x for x in outputs if x.startswith('extra:' + r + ':'))) for r, es in routes]
    keys = sorted({k for _, es in routes for e in es for k in outputs.get(e, [])})
    with ThreadPoolExecutor(24) as ex:
        info = dict(zip(keys, ex.map(lambda k: read(k, cache), keys)))
    pages, report = {}, []
    for route, engines in routes:
        code = page_code(route)
        if 'data-jed="' in code:
            continue  # the page already carries its own engine data section
        toks = set(IDENT.findall(code))
        rows = []
        for e in engines:
            for k in outputs.get(e, []):
                d = info[k]
                if 'error' in d:
                    report.append({'page': route, 'engine': e, 'doc': k, 'error': d['error']}); continue
                base = k.split('/')[-1]
                used = k in code or base in code
                hidden = [f for f in d['fields'] if f not in toks] if used else list(d['fields'])
                rows.append([k, e.split(':', 2)[2] if e.startswith('extra:') else e, len(hidden), len(d['fields']), d['kb']])
                report.append({'page': route, 'engine': e, 'doc': k, 'read_by_page': used, 'fields': len(d['fields']), 'hidden': len(hidden), 'hidden_names': hidden[:400], 'kb': d['kb']})
        if rows:
            seen, uniq = set(), []
            for r in sorted(rows, key=lambda r: (-r[2], r[0])):
                if r[0] not in seen:
                    seen.add(r[0]); uniq.append(r)
            pages[route] = uniq
    return pages, report


LOADER = """/* jh-engine-pages.js - generated by scripts/build_engine_pages.py on %(stamp)s; do not edit by hand.
   For every engine page: [document, engine, field names the page's own views never mention, field names, KB].
   Loaded on every page by sidebar.js (or by the page itself); on a listed page it hands the list to
   jh-engine-data.js, which adds the "Engine data" section under the page's own views. */
(function (w, d) {
  if (w.__jhEnginePagesLoaded) return;
  w.__jhEnginePagesLoaded = 1;
  if (!w.__jhChartModesHook) {   // %% change and YoY %% views on every chart (jh-chart-modes.js)
    w.__jhChartModesHook = 1;
    var cm = d.createElement('script'); cm.src = '/jh-chart-modes.js?v=20261211'; cm.defer = true; d.head.appendChild(cm);
  }
  if (!w.__jhLeadersFirstHook) {   // S&P 500 first, then the industry leaders largest first, in every table of stocks (jh-leaders-first.js)
    w.__jhLeadersFirstHook = 1;
    var lf = d.createElement('script'); lf.src = '/jh-leaders-first.js?v=20261212'; lf.defer = true; d.head.appendChild(lf);
  }
  if (!w.__jhLongHistoryHook) {   // the long view since 1996 with the change from a year earlier (jh-long-history.js)
    w.__jhLongHistoryHook = 1;
    var lh = d.createElement('script'); lh.src = '/jh-long-history.js?v=20261212d'; lh.defer = true; d.head.appendChild(lh);
  }
  if (!w.__jhTopChartHook) {   // a chart at the top of the table pages that opened with only tables (jh-top-chart.js)
    w.__jhTopChartHook = 1;
    var tc = d.createElement('script'); tc.src = '/jh-top-chart.js?v=20261213c'; tc.defer = true; d.head.appendChild(tc);
  }
  if (!w.__jhTableExportHook) {   // every table to a spreadsheet: save as CSV or copy for Excel (jh-table-export.js)
    w.__jhTableExportHook = 1;
    var tx = d.createElement('script'); tx.src = '/jh-table-export.js?v=20261230'; tx.defer = true; d.head.appendChild(tx);
  }
  if (!w.__jhEngineViewHook) {   // the picture that answers the page's question, first on the page (jh-engine-view.js)
    w.__jhEngineViewHook = 1;
    var ev = d.createElement('script'); ev.src = "/jh-engine-view.js?v=20261223"; ev.defer = true; d.head.appendChild(ev);
  }
  var M = %(map)s;
  var p = String(w.location && w.location.pathname || '/').replace(/^\\/+/, '');
  if (!p || /\\/$/.test(p)) p += 'index.html';
  else if (!/\\.html$/.test(p)) p = M[p + '.html'] ? p + '.html' : p + '/index.html';
  var rows = M[p];
  if (!rows) return;
  w.__jhEnginePages = rows;
  if (w.JHEngineData && w.JHEngineData.auto) {
    var go = function () { w.JHEngineData.auto(w, rows); };
    if (d.readyState === 'loading') d.addEventListener('DOMContentLoaded', go); else go();
    return;
  }
  if (d.querySelector('script[src*="jh-engine-data.js"]')) return;
  var s = d.createElement('script');
  s.src = '/jh-engine-data.js?v=%(ver)s';
  s.defer = true;
  d.head.appendChild(s);
})(window, document);
"""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--cache', default='/tmp/jh-engine-pages-cache')
    ap.add_argument('--report', default=None)
    ap.add_argument('--version', default=datetime.now(timezone.utc).strftime('%Y%m%d') + 'a')
    a = ap.parse_args()
    cache = Path(a.cache); cache.mkdir(parents=True, exist_ok=True)
    pages, report = build(cache)
    stamp = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')
    text = LOADER % {'stamp': stamp, 'map': json.dumps(pages, separators=(',', ':'), sort_keys=True), 'ver': a.version}
    (ROOT / 'jh-engine-pages.js').write_text(text, encoding='ascii')
    if a.report:
        Path(a.report).write_text(json.dumps(report, indent=1) + '\n')
    docs = sum(len(v) for v in pages.values())
    print(json.dumps({'pages': len(pages), 'documents': docs, 'fields': sum(r[3] for v in pages.values() for r in v),
                      'hidden': sum(r[2] for v in pages.values() for r in v), 'bytes': len(text)}))


if __name__ == '__main__':
    main()
