"""ops 10726 (watchlist task, read only): opens each free source the web search found (ops_10726_urls.json) once from AWS's
side and prints its status, type and first bytes (sheet names and first rows for spreadsheets), so a reader can be written for
the ones that answer. Nothing is written."""
import io
import json
import pathlib
import sys
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-national-stats" / "source"))
from ops_report import report  # noqa: E402


def fetch(u, data=None, headers=None):
    h = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36", "Accept": "*/*"}
    h.update(headers or {})
    try:
        with urllib.request.urlopen(urllib.request.Request(u, data=data, headers=h), timeout=60) as r:
            return r.status, r.headers.get("Content-Type", ""), r.read()
    except urllib.error.HTTPError as e:
        return e.code, "", e.read()[:300]
    except Exception as e:  # noqa: BLE001
        return None, "", repr(e).encode()[:200]


def sheet_head(raw, n=14):
    out = []
    try:
        import ns_read as NR
        rows = NR.xlsx_rows(raw)
        if isinstance(rows, dict):
            for k, v in list(rows.items())[:8]:
                out.append({"sheet": k, "rows": [[str(c)[:16] for c in (rr or [])[:12]] for rr in (v or [])[:n]]})
            return out
        return [{"rows": [[str(c)[:16] for c in (rr or [])[:12]] for rr in rows[:n]]}]
    except Exception as e:  # noqa: BLE001
        out.append({"ns_err": repr(e)[:120]})
    try:
        import openpyxl
        wb = openpyxl.load_workbook(io.BytesIO(raw), read_only=True, data_only=True)
        for ws in wb.worksheets[:6]:
            rows = []
            for i, r in enumerate(ws.iter_rows(values_only=True)):
                if i >= n:
                    break
                rows.append([str(c)[:18] if c is not None else "" for c in r[:14]])
            out.append({"sheet": ws.title, "rows": rows})
        return out
    except Exception as e:  # noqa: BLE001
        pass
    try:
        import xlrd
        wb = xlrd.open_workbook(file_contents=raw)
        for s in wb.sheets()[:6]:
            out.append({"sheet": s.name, "rows": [[str(c)[:18] for c in s.row_values(i)[:14]] for i in range(min(n, s.nrows))]})
        return out
    except Exception as e:  # noqa: BLE001
        return [{"err": repr(e)[:120]}]


def main():
    urls = json.loads((ROOT / "aws/ops/STAGED/ops_10726_urls.json").read_text())
    with report("ops_10726_probe") as r:
        for name, u in urls.items():
            if isinstance(u, dict):
                st, ct, raw = fetch(u["u"], data=u.get("data", "").encode() or None, headers=u.get("h"))
            else:
                st, ct, raw = fetch(u)
            head = None
            if raw[:2] == b"PK" or raw[:8] == b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1":
                head = json.dumps(sheet_head(raw), ensure_ascii=False)[:3500]
            else:
                import re as _re
                txt = raw.decode("utf-8", "replace")
                links = sorted(set(_re.findall(r'["\'(]([^"\'()<>\s]{4,300}\.xlsx?)["\')]', txt, _re.I)))
                head = ("LINKS " + " ".join(links)[:2500] + " | ") if links else ""
                head += txt[:1500].replace("\n", " ")
                if len(txt) > 3000:
                    head += " ... TAIL " + txt[-1500:].replace("\n", " ")
            r.log("PROBE|%s|%s|%s|%d bytes|%s" % (name, st, ct[:40], len(raw), head))
        r.ok("probed %d" % len(urls))


if __name__ == "__main__":
    main()
