"""justhodl-ofr-stfm offline tests: the daily refresh of the OFR bank.  No network, no AWS.

The bank had no refresh: a banked mnemonic was never fetched again and every series file stayed as written on
2026-08-06 (ops 6893).  These hold the refresh to its contract - every series of the five datasets reaches the bank,
a file is written only when its observations changed, a truncated answer never replaces a full history, one failing
dataset does not stop the others, and a dry run writes nothing.  Since 2026-12-06 the hedge fund monitor's four
datasets are refreshed the same way (ops 7259: 495 of its 497 series had fallen behind).

Run: python3 aws/lambdas/justhodl-ofr-stfm/tests/run_tests.py
"""
import copy
import gzip
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, "..", "source"), os.path.join(HERE, "..", "..", "..", "shared")]
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("AWS_ACCESS_KEY_ID", "test")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "test")

import ofr_refresh as R  # noqa: E402

NOW = "2026-11-21T02:29:00+00:00"
BASE = "https://example.invalid/v1"


def body(rows, name="A series"):
    return {"timeseries": {"aggregation": [list(r) for r in rows]}, "metadata": {"mnemonic": name, "description": {"name": name}}}


def daily(n, last_value=3.91):
    rows = [["2026-%02d-%02d" % (1 + i // 28, 1 + i % 28), 3.0 + i / 1000.0] for i in range(n)]
    rows[-1][1] = last_value
    return rows


class Source:
    """A stand-in for the OFR API: one answer per dataset, gzip like the real one."""

    def __init__(self):
        self.data = {"fnyr": {"FNYR-SOFR-A": body(daily(40)), "FNYR-EFFR-A": body(daily(40, 3.88))},
                     "repo": {"REPO-TRI_AR_OO-P": body(daily(30)), "REPO-GCF_AR_OO-P": body(daily(30, 3.95))},
                     "nypd": {"NYPD-PD_AFtD_T-A": body([["2026-11-04", 9.0e10], ["2026-11-11", 1.0e11]])},
                     "mmf": {"MMF-MMF_RP_TOT-M": body([["2026-09-30", 2.9e12], ["2026-10-31", 3.0e12]])},
                     "tyld": {"TYLD-TCMR-10Yr-A": body(daily(20, 4.1))},
                     "ficc": {"FICC-SPONSORED_REPO_VOL": body(daily(25, 1.08e12))},
                     "tff": {"TFF-LF_TREAS_SHORT_POS10YREQV": body([["2026-11-10", 8.8e11], ["2026-11-17", 8.9e11]])},
                     "scoos": {"SCOOS-NET_HF_CREDITTERMS": body([["2026-06-30", 5.0], ["2026-09-30", 5.88]])},
                     "fpf": {"FPF-ALLQHF_NAV_SUM": body([["2026-03-31", 5.4e12], ["2026-06-30", 5.5e12]])}}
        self.calls, self.broken = [], set()

    def fetch(self, url):
        self.calls.append(url)
        ds = url.rsplit("=", 1)[-1]
        if ds in self.broken:
            raise OSError("connection reset")
        return gzip.compress(json.dumps({"short_name": ds, "long_name": ds.upper(), "timeseries": self.data[ds]}).encode())


class Bank(dict):
    def put(self, key, payload):
        self[key] = payload
        self.puts = getattr(self, "puts", 0) + 1

    def doc(self, key):
        return json.loads(gzip.decompress(self[key]))


def run(src, bank, known, **kw):
    return R.refresh(src.fetch, bank.put, known, BASE, kw.pop("datasets", R.DATASETS), NOW, kw.pop("prefix", "data/warm/ofr/series/"),
                     log=lambda *_: None, **kw)


def test_first_refresh_banks_every_series_in_the_layout_the_board_reads():
    src, bank, known = Source(), Bank(), {}
    out = run(src, bank, known)
    assert out["written"] == 7 and out["unchanged"] == 0 and not out["failed"] and not out["shrank"], out
    assert [u.rsplit("=", 1)[-1] for u in src.calls] == list(R.DATASETS)
    doc = bank.doc("data/warm/ofr/series/FNYR-SOFR-A.json.gz")
    assert doc["mnemonic"] == "FNYR-SOFR-A" and doc["as_of"] == NOW and doc["refreshed_by"] == "dataset"
    assert doc["source_url"] == BASE + "/series/dataset?dataset=fnyr"
    assert doc["payload"]["FNYR-SOFR-A"]["timeseries"]["aggregation"][-1][1] == 3.91      # the /series/full shape, one level in
    assert known["FNYR-SOFR-A"][1:] == [40, "2026-02-12"] and len(known) == 7
    assert out["datasets"]["repo"] == {"series": 2, "written": 2, "unchanged": 0}


def test_a_second_run_on_an_unchanged_source_writes_nothing():
    src, bank, known = Source(), Bank(), {}
    run(src, bank, known)
    before = bank.puts
    out = run(src, bank, known)
    assert out["written"] == 0 and out["unchanged"] == 7 and bank.puts == before, out


def test_only_the_series_that_gained_an_observation_is_written():
    src, bank, known = Source(), Bank(), {}
    run(src, bank, known)
    src.data["fnyr"]["FNYR-SOFR-A"]["timeseries"]["aggregation"].append(["2026-11-20", 3.92])
    out = run(src, bank, known)
    assert out["written_ids"] == ["FNYR-SOFR-A"] and out["unchanged"] == 6, out
    assert bank.doc("data/warm/ofr/series/FNYR-SOFR-A.json.gz")["payload"]["FNYR-SOFR-A"]["timeseries"]["aggregation"][-1] == ["2026-11-20", 3.92]
    assert known["FNYR-SOFR-A"][1:] == [41, "2026-11-20"]


def test_a_revised_value_is_a_change_and_metadata_alone_is_not():
    src, bank, known = Source(), Bank(), {}
    run(src, bank, known)
    src.data["repo"]["REPO-TRI_AR_OO-P"]["metadata"]["description"]["name"] = "renamed"
    assert run(src, bank, known)["written"] == 0
    src.data["repo"]["REPO-TRI_AR_OO-P"]["timeseries"]["aggregation"][5][1] = 9.99
    assert run(src, bank, known)["written_ids"] == ["REPO-TRI_AR_OO-P"]


def test_a_truncated_answer_never_replaces_a_full_history():
    src, bank, known = Source(), Bank(), {}
    run(src, bank, known)
    full = bank["data/warm/ofr/series/FNYR-SOFR-A.json.gz"]
    src.data["fnyr"]["FNYR-SOFR-A"] = body(daily(10))
    out = run(src, bank, known)
    assert out["shrank"] == [{"mnemonic": "FNYR-SOFR-A", "banked_rows": 40, "source_rows": 10}] and out["written"] == 0, out
    assert bank["data/warm/ofr/series/FNYR-SOFR-A.json.gz"] == full and known["FNYR-SOFR-A"][1] == 40
    src.data["fnyr"]["FNYR-SOFR-A"] = body(daily(38))          # a few revised points fewer is still the series
    assert run(src, bank, known)["written_ids"] == ["FNYR-SOFR-A"]


def test_one_failing_dataset_does_not_stop_the_others_and_is_retried():
    src, bank, known = Source(), Bank(), {}
    src.broken = {"repo"}
    out = run(src, bank, known)
    assert out["written"] == 5 and "OSError" in out["datasets"]["repo"]["error"] and out["datasets"]["nypd"]["written"] == 1, out
    assert "REPO-TRI_AR_OO-P" not in known
    src.broken = set()
    assert sorted(run(src, bank, known)["written_ids"]) == ["REPO-GCF_AR_OO-P", "REPO-TRI_AR_OO-P"]


def test_a_failed_put_keeps_the_old_signature_so_the_next_run_writes_it():
    src, bank, known = Source(), Bank(), {}
    run(src, bank, known)
    src.data["tyld"]["TYLD-TCMR-10Yr-A"]["timeseries"]["aggregation"].append(["2026-11-20", 4.2])
    old = list(known["TYLD-TCMR-10Yr-A"])

    def failing(key, payload):
        raise OSError("slow down")

    out = R.refresh(src.fetch, failing, known, BASE, R.DATASETS, NOW, "data/warm/ofr/series/", log=lambda *_: None)
    assert out["written"] == 0 and out["failed"][0]["mnemonic"] == "TYLD-TCMR-10Yr-A" and known["TYLD-TCMR-10Yr-A"] == old, out
    assert run(src, bank, known)["written_ids"] == ["TYLD-TCMR-10Yr-A"]


def test_a_dry_run_reports_and_writes_nothing():
    src, bank, known = Source(), Bank(), {}
    out = run(src, bank, known, dry_run=True)
    assert out["dry_run"] and out["written"] == 7 and len(bank) == 0 and known == {}, out
    assert out["newest"] and max(out["newest"]) == "2026-11-11"


def test_the_hedge_fund_pair_keeps_its_bare_layout():
    src, bank, known = Source(), Bank(), {}
    out = run(src, bank, known, datasets=R.HF_DATASETS, prefix="data/warm/ofr-hfm/series/", layout="raw")
    # since 2026-12-06 every hedge-fund-monitor dataset is kept level, not the sponsored-repo pair alone
    assert R.HF_DATASETS == ("ficc", "tff", "scoos", "fpf")
    assert out["written_ids"] == ["FICC-SPONSORED_REPO_VOL", "TFF-LF_TREAS_SHORT_POS10YREQV", "SCOOS-NET_HF_CREDITTERMS", "FPF-ALLQHF_NAV_SUM"]
    assert list(bank.doc("data/warm/ofr-hfm/series/TFF-LF_TREAS_SHORT_POS10YREQV.json.gz")) == ["TFF-LF_TREAS_SHORT_POS10YREQV"]
    again = run(src, bank, known, datasets=R.HF_DATASETS, prefix="data/warm/ofr-hfm/series/", layout="raw")
    assert again["written"] == 0 and again["unchanged"] == 4
    doc = bank.doc("data/warm/ofr-hfm/series/FICC-SPONSORED_REPO_VOL.json.gz")
    assert list(doc) == ["FICC-SPONSORED_REPO_VOL"] and "timeseries" in doc["FICC-SPONSORED_REPO_VOL"]


def test_plain_and_gzip_answers_and_odd_envelopes():
    plain = json.dumps({"timeseries": {"A": body([["2026-01-02", 1.0]])}}).encode()
    assert R.unzip(plain) == plain and R.unzip(gzip.compress(plain)) == plain
    assert set(R.series_of(json.loads(plain))) == {"A"} and R.series_of([]) == {} and R.series_of({"timeseries": {"A": 5}}) == {}
    assert R.newest(body([["2026-01-02", 1.0], ["2026-01-05", None]])) == ("2026-01-02", 1)
    assert R.newest({"timeseries": {}}) == (None, 0)
    assert R.signature(body([["2026-01-02", 1.0]], "x")) == R.signature(body([["2026-01-02", 1.0]], "y"))
    assert R.signature(body([["2026-01-02", 1.0]])) != R.signature(body([["2026-01-02", 1.1]]))


class FakeS3:
    def __init__(self, objects=None):
        self.objects, self.puts = dict(objects or {}), []

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise KeyError(Key)

        class Body:
            def __init__(self, raw):
                self.raw = raw

            def read(self):
                return self.raw
        return {"Body": Body(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.objects[Key] = Body
        self.puts.append((Key, kw))


def handler_with(src, s3):
    import lambda_function as lf
    lf.s3 = s3
    lf.snapshot = None
    lf.time.sleep = lambda *_: None
    catalog = sorted(m for ds in R.DATASETS for m in src.data[ds])

    def fetch(url):
        if url.endswith("/metadata/mnemonics") and "/hf/" not in url:
            return json.dumps(catalog + ["X%03d" % i for i in range(60)]).encode()     # discovery wants more than 50 names
        if "/hf/" in url and url.endswith("/metadata/mnemonics"):
            return json.dumps(sorted(src.data["ficc"])).encode()
        if "/series/full?mnemonic=" in url:
            m = url.rsplit("=", 1)[-1]
            for ds in src.data.values():
                if m in ds:
                    return json.dumps({m: ds[m]}).encode()
            raise OSError("404")
        raise AssertionError(url)

    lf._fetch = fetch
    lf._fetch_dataset = src.fetch
    return lf


def test_the_engine_refreshes_a_bank_that_was_complete_and_frozen():
    src = Source()
    frozen = {m: body(daily(5)) for ds in R.DATASETS for m in src.data[ds]}
    state = {"done": sorted(frozen) + ["X%03d" % i for i in range(60)], "catalog": sorted(frozen) + ["X%03d" % i for i in range(60)], "status": "COMPLETE-maintaining"}
    s3 = FakeS3({"data/warm/ofr/state.json": json.dumps(state).encode(),
                 "data/warm/ofr-hfm/state.json": json.dumps({"done": ["FICC-SPONSORED_REPO_VOL"], "catalog": ["FICC-SPONSORED_REPO_VOL"], "refresh_cursor": 0}).encode()})
    lf = handler_with(src, s3)
    res = json.loads(lf.lambda_handler({}, None)["body"])
    assert res["refresh"]["written"] == 7 and res["refresh_problems"] == {"shrank": 0, "failed": 0, "datasets": {}}, res
    assert res["hf_refresh"]["written"] == 4                 # the pair's dataset and the monitor's three others
    sofr = json.loads(gzip.decompress(s3.objects["data/warm/ofr/series/FNYR-SOFR-A.json.gz"]))
    assert len(sofr["payload"]["FNYR-SOFR-A"]["timeseries"]["aggregation"]) == 40
    saved = json.loads(s3.objects["data/warm/ofr/state.json"])
    assert saved["refresh"]["written"] == 7 and saved["series"]["FNYR-SOFR-A"][2] == "2026-02-12" and saved["status"] == "COMPLETE-maintaining"
    hf_put = [kw for key, kw in s3.puts if key.endswith("FICC-SPONSORED_REPO_VOL.json.gz")][-1]
    assert hf_put == {"ContentType": "application/json", "ContentEncoding": "gzip"}, hf_put
    res2 = json.loads(lf.lambda_handler({}, None)["body"])
    assert res2["refresh"]["written"] == 0 and res2["refresh"]["unchanged"] == 7 and res2["hf_refresh"]["written"] == 0
    assert len([1 for key, _ in s3.puts if "/ofr/series/" in key]) == 7          # the second run wrote no funding series again


def test_the_engine_dry_run_writes_nothing_at_all():
    src = Source()
    s3 = FakeS3({"data/warm/ofr/state.json": json.dumps({"done": [], "catalog": []}).encode()})
    lf = handler_with(src, s3)
    res = json.loads(lf.lambda_handler({"dry_run": True}, None)["body"])
    assert res["dry_run"] and len(res["would_write"]) == 7 and res["hf"]["would_write"] == ["FICC-SPONSORED_REPO_VOL", "TFF-LF_TREAS_SHORT_POS10YREQV", "SCOOS-NET_HF_CREDITTERMS", "FPF-ALLQHF_NAV_SUM"], res
    assert s3.puts == []


# ---- the funding page's feed (ofr_page, 2026-12-12): rebuilt from the bank every run ----------------------------------
import ofr_page as P  # noqa: E402

FSI_CSV = "Date,OFR FSI,Credit,Equity valuation,Safe assets,Funding,Volatility\n" + "\n".join(
    "2026-%02d-%02d,%.3f,%.3f,0.2,0.3,0.4,0.5" % (1 + i // 28, 1 + i % 28, -1.0 + i / 100.0, i / 1000.0) for i in range(60))


def test_page_stats_are_measured_on_the_observations_only():
    rows = P.rows_of([["2026-01-02", 1.0], ["2026-01-01", 0.5], ["2026-01-03", None], ["bad"], ["2026-01-04", "nan"]])
    assert rows == [("2026-01-01", 0.5), ("2026-01-02", 1.0)], rows
    st = P.stats(P.rows_of(daily(30)))
    assert st["latest"] == 3.91 and st["as_of"] == "2026-02-02" and st["d1"] == round(3.91 - 3.028, 4) and st["d20"] is not None
    assert st["z_1y"] > 3                                   # the last point jumps far above a slowly rising line
    assert P.stats([]) is None and P.stats([("2026-01-01", 2.0)])["d1"] is None


def test_page_venues_take_the_newer_of_preliminary_and_final():
    rows = {"REPO-DVP_AR_TOT-F": [["2026-03-31", 3.7]], "REPO-DVP_AR_TOT-P": [["2026-12-09", 4.1], ["2026-12-10", 4.17]],
            "REPO-DVP_TV_TOT-P": [["2026-12-10", 3.2e12]], "MMF-MMF_TOT-M": [["2026-09-30", 8.3e12], ["2026-10-31", 8.47e12]],
            "NYPD-PD_AFtD_TOT-A": [["2015-01-07", 1e11], ["2026-12-02", 1.6e11]]}
    feed, shard = P.build(sorted(rows), lambda m: rows.get(m), FSI_CSV, NOW)
    dvp = feed["repo"]["venues"]["DVP"]
    assert dvp["rate_pct"] == 4.17 and dvp["rate_mnemonic"] == "REPO-DVP_AR_TOT-P" and dvp["vol_mn"] == 3.2e12, dvp
    assert feed["mmf"]["families"]["TOT"]["as_of"] == "2026-10-31" and feed["mmf"]["picks"]["total_net_assets"]["latest"] == 8.47e12
    assert feed["nypd_fails_cross"]["ftd_tot"]["start"] == "2015-01-07" and feed["nypd_fails_cross"]["ftd_tot"]["as_of"] == "2026-12-02"
    assert feed["fsi"]["as_of"] == "2026-03-04" and feed["fsi"]["n_obs"] == 60 and feed["fsi"]["pctile_full"] == 100.0
    assert feed["fsi"]["components"]["credit"] == 0.059 and set(feed["fsi"]["components"]) == {"credit", "equity_valuation", "funding", "safe_assets", "volatility"}
    assert feed["observations"] == {"series_read": 5, "newest": "2026-12-10"} and feed["health"]["errors"] == {}
    assert set(shard["series"]) == set(rows) | {"FSI"} and shard["series"]["REPO-DVP_AR_TOT-P"]["d"]["2026-12-10"] == 4.17
    assert feed["catalog"] == {"repo": ["REPO-DVP_AR_TOT-F", "REPO-DVP_AR_TOT-P", "REPO-DVP_TV_TOT-P"], "mmf": ["MMF-MMF_TOT-M"]}


def test_page_shard_keeps_recent_days_whole_and_samples_older_months():
    rows = [("2025-%02d-%02d" % (1 + i // 28, 1 + i % 28), float(i)) for i in range(336)]
    pk = P.pack(rows)
    assert len(pk["d"]) == P.RECENT and min(pk["d"]) == rows[36][0]
    assert sorted(pk["w"]) == ["2025-01-28", "2025-02-08"], sorted(pk["w"])      # the last banked day of each older month


def test_page_an_unreadable_series_or_stress_index_is_named_never_invented():
    def read(m):
        if m == "MMF-MMF_TOT-M":
            raise OSError("gone")
        return [["2026-12-10", 4.0]]
    feed, shard = P.build(["REPO-GCF_AR_TOT-P", "MMF-MMF_TOT-M"], read, "Date,Other\n2026-01-01,1\n", NOW)
    assert "mmf" not in feed and feed["health"]["errors"]["MMF-MMF_TOT-M"].startswith("OSError")
    assert "fsi" not in feed and "OFR FSI" in feed["health"]["errors"]["fsi"] and "FSI" not in shard["series"]
    feed2, _ = P.build(["REPO-GCF_AR_TOT-P"], read, None, NOW)
    assert feed2["health"]["errors"]["fsi"] == "fsi.csv could not be fetched" and feed2["repo"]["venues"]["GCF"]["rate_pct"] == 4.0


def test_the_engine_publishes_the_page_feed_from_the_bank_it_just_refreshed():
    src = Source()
    src.data["repo"]["REPO-GCF_TV_TOT-P"] = body(daily(30, 2.9e11))
    state = {"done": [], "catalog": None}
    s3 = FakeS3({"data/warm/ofr-hfm/state.json": json.dumps({"done": [], "catalog": []}).encode()})
    lf = handler_with(src, s3)
    fetch = lf._fetch
    lf._fetch = lambda url: FSI_CSV.encode() if url == lf.FSI_URL else fetch(url)
    res = json.loads(lf.lambda_handler({}, None)["body"])
    assert res["page"]["errors"] == 0 and res["page"]["fsi_as_of"] == "2026-03-04", res["page"]
    feed = json.loads(s3.objects["data/ofr-stfm.json"])
    assert feed["repo"]["venues"]["GCF"]["vol_mn"] == 2.9e11 and feed["mmf"]["families"]["RP"]["latest"] == 3.0e12
    assert json.loads(s3.objects["data/history/ofr-stfm-charts.json"])["series"]["FSI"]["d"]["2026-03-04"] == -0.41
    assert json.loads(s3.objects["data/ofr-fsi.json"])["fsi"]["latest"] == -0.41
    order = [k for k, _ in s3.puts if k in ("data/history/ofr-stfm-charts.json", "data/ofr-stfm.json")]
    assert order == ["data/history/ofr-stfm-charts.json", "data/ofr-stfm.json"]          # the shard first: the feed names it
    assert state  # noqa


def main():
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    for name, fn in tests:
        fn()
    print("justhodl-ofr-stfm: %d tests passed" % len(tests))


if __name__ == "__main__":
    main()
