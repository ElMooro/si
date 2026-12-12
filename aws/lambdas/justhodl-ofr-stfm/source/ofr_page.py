"""The funding page's feed, rebuilt from the OFR bank every run (2026-12-12, ops 7542/7547).

data/ofr-stfm.json and data/history/ofr-stfm-charts.json are what ofr.html (the short-term funding desk), the
eurodollar, credit, liquidity, morning and risk-gate engines read.  Their writer was lost when the bank was rebuilt in
August, so both stood at 2026-08-05 while the bank itself was refreshed daily from 2026-11-21 (ops 6893).  This module
builds both documents in the layout they always had, from the banked series files and the OFR Financial Stress Index
(financialresearch.gov fsi.csv, free and keyless), so the page and its readers see today's observations again.

Nothing is made up: a block whose series cannot be read is left out and named in health.errors.
"""
import csv
import io
import math
from datetime import date

ORDER = (("DVP", "Bilateral cleared (FICC DVP)"), ("TRI", "Triparty (BNY)"), ("GCF", "Interdealer GCF"))
FAMILIES = (("AG", "agency_holdings", "MMF-MMF_AG_TOT-M"), ("BRA", "bank_repo_agreements", "MMF-MMF_BRA_TOT-M"),
            ("OA", "other_assets", "MMF-MMF_OA_TOT-M"), ("RP", "repo_holdings", "MMF-MMF_RP_TOT-M"),
            ("T", "treasury_holdings", "MMF-MMF_T_TOT-M"), ("TOT", "total_net_assets", "MMF-MMF_TOT-M"))
FAILS = (("ftd_tot", "NYPD-PD_AFtD_TOT-A"), ("ftr_tot", "NYPD-PD_AFtR_TOT-A"))
FSI_PARTS = (("Credit", "credit"), ("Equity valuation", "equity_valuation"), ("Funding", "funding"),
             ("Safe assets", "safe_assets"), ("Volatility", "volatility"))
RECENT = 300            # daily points kept whole in the chart shard; older history is sampled once a month
SOURCE = ("OFR Short-Term Funding Monitor v1 API (data.financialresearch.gov) — repo market, money market funds, "
          "FR2004 mirror. Values as published; repo volumes in US dollars, rates in percent.")


def rows_of(rows):
    """[(YYYY-MM-DD, float)] sorted by date, one per date (the last one given), no gaps filled."""
    out = {}
    for r in rows or []:
        try:
            d, v = str(r[0])[:10], r[1]
            if v is None:
                continue
            v = float(v)
            if math.isfinite(v):
                out[d] = v
        except (TypeError, ValueError, IndexError):
            continue
    return sorted(out.items())


def _num(v):
    return round(v, 2) if abs(v) >= 1e4 or v == int(v) else round(v, 4)


def stats(rows):
    """latest, as_of, change over 1 and 20 observations, z-score against the last 365 days of observations."""
    if not rows:
        return None
    last_d, last = rows[-1]
    out = {"latest": _num(last), "as_of": last_d,
           "d1": _num(last - rows[-2][1]) if len(rows) > 1 else None,
           "d20": _num(last - rows[-21][1]) if len(rows) > 20 else None, "z_1y": None}
    y, m, d = (int(x) for x in last_d.split("-"))
    floor = date(y - 1, m, min(d, 28)).isoformat()
    win = [v for dd, v in rows if dd > floor]
    if len(win) >= 10:
        mu = sum(win) / len(win)
        sd = math.sqrt(sum((v - mu) ** 2 for v in win) / (len(win) - 1))
        if sd > 0:
            out["z_1y"] = round((last - mu) / sd, 2)
    return out


def pack(rows):
    """{d: last RECENT points, w: one point per month before them} - the shard layout the page's packRows reads."""
    recent, older = rows[-RECENT:], rows[:-RECENT]
    month = {}
    for d, v in older:
        month[d[:7]] = (d, v)
    return {"d": {d: _num(v) for d, v in recent}, "w": {d: _num(v) for d, v in month.values()}}


def newer(a, b):
    """Of a preliminary (-P) and final (-F) series, the one whose last observation is later."""
    if not a:
        return b
    if not b:
        return a
    return a if a[1][-1][0] >= b[1][-1][0] else b


def fsi_block(text):
    """The OFR Financial Stress Index from its csv: latest reading, components, place in its own history."""
    reader = csv.DictReader(io.StringIO(text))
    cols = {(c or "").strip(): c for c in (reader.fieldnames or [])}
    date_col = next((cols[k] for k in cols if k.lower() in ("date", "")), None) or (reader.fieldnames or [None])[0]
    main = cols.get("OFR FSI")
    if not main or not date_col:
        raise ValueError("fsi.csv has no OFR FSI column")
    series, parts = [], {k: [] for _, k in FSI_PARTS}
    for r in reader:
        d = str(r.get(date_col) or "").strip()[:10]
        try:
            v = float(r[main])
        except (TypeError, ValueError):
            continue
        if len(d) != 10 or not math.isfinite(v):
            continue
        series.append((d, v))
        for label, key in FSI_PARTS:
            try:
                parts[key].append((d, float(r[cols[label]])))
            except (KeyError, TypeError, ValueError):
                pass
    series = rows_of(series)
    if len(series) < 30:
        raise ValueError("fsi.csv has %d readings" % len(series))
    st = stats(series)
    last = series[-1][1]
    block = {"latest": round(last, 3), "as_of": st["as_of"], "d1": round(last - series[-2][1], 3), "start": series[0][0],
             "n_obs": len(series), "pctile_full": round(100.0 * sum(1 for _, v in series if v <= last) / len(series), 1),
             "z_1y": st["z_1y"], "components": {},
             "read": "OFR composite of 33 stress variables since 2000; 0 = normal, positive = stressed."}
    for _, key in FSI_PARTS:
        p = rows_of(parts[key])
        if p and p[-1][0] == st["as_of"]:
            block["components"][key] = round(p[-1][1], 3)
    return block, series


def build(catalog, read_rows, fsi_text, now):
    """-> (feed, shard).  read_rows(mnemonic) -> raw [[date, value], ...] or None; fsi_text is the csv or None."""
    errors, series = {}, {}
    repo_ids = sorted(m for m in catalog if m.startswith("REPO-"))
    mmf_ids = sorted(m for m in catalog if m.startswith("MMF-"))
    wanted = repo_ids + mmf_ids + [m for _, m in FAILS if m in catalog]
    for m in wanted:
        try:
            rows = rows_of(read_rows(m))
        except Exception as e:  # noqa: BLE001 - one unreadable file costs that series, not the feed
            errors[m] = "%s: %s" % (type(e).__name__, str(e)[:60])
            continue
        if rows:
            series[m] = rows
    feed = {"engine": "justhodl-ofr-stfm", "version": "2.0.0", "generated_at": now, "source": SOURCE,
            "catalog": {"repo": repo_ids, "mmf": mmf_ids}}
    ok = 0
    repo = {"venues": {}, "series": {}}
    for m in repo_ids:
        if m in series:
            repo["series"][m] = stats(series[m])
    for v, _ in ORDER:
        rate = newer(*[(k, series[k]) if k in series else None for k in ("REPO-%s_AR_TOT-P" % v, "REPO-%s_AR_TOT-F" % v)])
        vol = newer(*[(k, series[k]) if k in series else None for k in ("REPO-%s_TV_TOT-P" % v, "REPO-%s_TV_TOT-F" % v)])
        if not rate and not vol:
            continue
        rs, vs = stats(rate[1]) if rate else {}, stats(vol[1]) if vol else {}
        repo["venues"][v] = {"rate_pct": rs.get("latest"), "rate_mnemonic": rate[0] if rate else None,
                             "rate_as_of": rs.get("as_of"), "vol_mn": vs.get("latest"), "vol_z_1y": vs.get("z_1y"),
                             "vol_mnemonic": vol[0] if vol else None, "vol_as_of": vs.get("as_of")}
    repo["n_series"] = len(repo["series"])
    if repo["series"]:
        feed["repo"] = repo
        ok += 1
    else:
        errors["repo"] = "no repo series could be read"
    mmf = {"picks": {}, "families": {}, "series": {}}
    for m in mmf_ids:
        if m in series:
            mmf["series"][m] = stats(series[m])
    for fam, name, pick in FAMILIES:
        if pick in series:
            st = stats(series[pick])
            mmf["picks"][name] = dict({"mnemonic": pick}, **st)
            mmf["families"][fam] = dict({"pick": pick, "n_members": 1, "members": [pick]}, **st)
    if mmf["families"]:
        feed["mmf"] = mmf
        ok += 1
    else:
        errors["mmf"] = "no money market fund series could be read"
    fails = {}
    for key, m in FAILS:
        if m in series:
            fails[key] = dict({"mnemonic": m}, **stats(series[m]), start=series[m][0][0])
    if fails:
        feed["nypd_fails_cross"] = fails
    shard_series = {m: pack(rows) for m, rows in series.items()}
    if fsi_text:
        try:
            feed["fsi"], fsi_rows = fsi_block(fsi_text)
            shard_series["FSI"] = pack(fsi_rows)
        except Exception as e:  # noqa: BLE001 - the stress index is one block; the funding desk stands without it
            errors["fsi"] = "%s: %s" % (type(e).__name__, str(e)[:80])
    else:
        errors["fsi"] = "fsi.csv could not be fetched"
    dates = [rows[-1][0] for rows in series.values()]
    feed["observations"] = {"series_read": len(series), "newest": max(dates) if dates else None}
    feed["charts_shard"] = {"key": "data/history/ofr-stfm-charts.json", "n_series": len(shard_series)}
    feed["health"] = {"ok_blocks": ok, "errors": errors}
    shard = {"generated_at": now, "n_series": len(shard_series), "series": shard_series}
    return feed, shard
