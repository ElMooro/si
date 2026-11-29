"""justhodl-trade-map offline tests: what is taken from the two documents, what is left undefined, the refusal rule,
whole runs.  No network, no AWS.  The two documents here are made up, in the exact shape of the engines' own.

Run: python3 aws/lambdas/justhodl-trade-map/tests/run_tests.py
"""
import io
import json
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))


class FakeS3:
    def __init__(self):
        self.store, self.puts = {}, []

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError("NoSuchKey")
        return {"Body": io.BytesIO(self.store[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body if isinstance(Body, bytes) else Body.encode()
        self.puts.append(Key)


FAKE = FakeS3()
boto3 = types.ModuleType("boto3")
boto3.client = lambda *a, **k: FAKE
sys.modules["boto3"] = boto3

import tm_build as B            # noqa: E402
import lambda_function as L     # noqa: E402


def leg(now, before, status="defined", ports=None):
    out = {"comparison": {"percent": None if status != "defined" else (now / before - 1.0) * 100.0, "status": status, "delta_metric_tons_per_day": now - before},
           "current_7d": {"mean_metric_tons_per_day": now, "start": "2026-11-14", "end": "2026-11-20", "status": "complete"},
           "previous_28d": {"mean_metric_tons_per_day": before, "start": "2026-10-17", "end": "2026-11-13", "status": "complete"}}
    if ports is not None:
        out["matched_ports"] = ports
    return out


def window(mean, status="complete"):
    return {"mean": mean, "status": status, "available_days": 7, "expected_days": 7}


def entity(eid, name, family, now=40.0, prior=32.0, pre=38.0, yoy="defined", countries=()):
    return {"entity_id": eid, "names": [name], "family": family, "countries": list(countries), "last_observation_date": "2026-11-22", "current_7d": window(now), "previous_30d": window(39.0),
            "prior_year_7d": window(prior), "preceding_358d": window(pre), "year_over_year": {"percent": (now / prior - 1) * 100 if yoy == "defined" else None, "status": yoy},
            "versus_preceding_358d": {"percent": (now / pre - 1) * 100, "status": "defined"}, "observations": [{"count": 1}] * 400}


def documents(n_ports=1600, n_countries=120, straits=None):
    straits = list(B.STRAITS) if straits is None else straits
    ref = [{"attributes": {"portid": "port%d" % i, "portname": "Port %d" % i, "ISO3": "C%02d" % (i % n_countries), "country": "Country %d" % (i % n_countries), "lat": -60 + (i % 120), "lon": -170 + (i % 340) + 0.1234, "vessel_count_total": 100 + i}}
           for i in range(n_ports)]
    ref.append({"attributes": {"portid": "nowhere", "portname": "No coordinates", "ISO3": "C01", "lat": None, "lon": None}})
    pw = {"generated_at": "2026-11-29T11:20:50+00:00", "attribution": "IMF PortWatch", "history_through": {"choke": "2026-11-22", "ports": "2026-11-20"},
          "measurement_review": {"contract": "portwatch-calendar-measurements.v1", "definitions": {"interpretation": "A change in vessel calls is not a change in tons."},
                                 "entities": [entity("chokepoint%d" % (i + 1), n, "choke") for i, n in enumerate(straits)] + [entity("port3", "", "ports", countries=["Country 3"]), entity("port4", "Port four", "ports", yoy="zero_comparison_denominator")]},
          "port_reference_review": ref,
          "disruption_reference": [{"eventname": "E%d" % i, "htmlname": "Event %d" % i, "eventtype": "TC", "alertlevel": "RED", "country": "X", "fromdate": 1772323200000 + i * 86400000, "todate": None if i == 59 else 1772323200000 + (i + 3) * 86400000, "lat": 1.234, "long": 5.678, "n_affectedports": i} for i in range(60)]}
    ports = [{"port_id": "port%d" % i, "country_code": "C%02d" % (i % n_countries), "names": ["Port %d" % i], "last_observation_date": "2026-11-20",
              "legs": {"export": leg(1000.0 + i, 800.0 + i), "import": leg(0.0, 0.0, "zero_denominator") if i % 5 == 0 else leg(500.0, 1000.0)}, "observations": [{"date": "x"}] * 42} for i in range(n_ports)]
    ports.append({"port_id": "nowhere", "country_code": "C01", "names": ["No coordinates"], "last_observation_date": "2026-11-20", "legs": {"export": leg(1.0, 1.0), "import": leg(1.0, 1.0)}})
    pc = {"generated_at": "2026-11-29T12:40:37+00:00", "latest_data_date": "2026-11-20",
          "measurement_review": {"contract": "port-cargo-calendar-measurements.v1", "source_latest_date": "2026-11-20", "definitions": {"interpretation": "Descriptive estimated shipment weight."},
                                 "covered_port_cohort": {"legs": {"export": leg(30135600.3, 30294003.4, ports=n_ports), "import": leg(31739860.7, 32616825.75, ports=n_ports)}},
                                 "countries": [{"country_code": "C%02d" % i, "population_ports": 3, "legs": {"export": leg(100.0 + i, 80.0, ports=3), "import": leg(50.0, 100.0, ports=2)}} for i in range(n_countries)],
                                 "ports": ports}}
    return pw, pc


def test_takes_the_engines_own_figures_and_places_every_port_by_the_catalogue():
    pw, pc = documents()
    doc = B.build(pw, pc, "2026-11-29T13:10:00+00:00")
    assert B.check(doc) is None and doc["schema"] == B.SCHEMA and doc["counts"] == {"ports": 1600, "countries": 120, "chokepoints": 28, "chokepoints_placed": 28, "call_ports": 2, "notices": B.NOTICES}
    assert doc["as_of"] == {"cargo": "2026-11-20", "calls_ports": "2026-11-20", "calls_chokepoints": "2026-11-22"} and doc["cargo"]["window"] == {"now": ["2026-11-14", "2026-11-20"], "before": ["2026-10-17", "2026-11-13"]}
    row = dict(zip(doc["cargo"]["port_cols"], doc["cargo"]["ports"][7]))
    assert row == {"id": "port7", "name": "Port 7", "iso3": "C07", "lon": round(-170 + 7 + 0.1234, 3), "lat": -53, "exp_now": 1007, "exp_before": 807, "exp_pct": round((1007 / 807 - 1) * 100, 2), "imp_now": 500, "imp_before": 1000, "imp_pct": -50.0, "last": "2026-11-20"}
    assert doc["cargo"]["world"]["export"] == {"now": 30135600, "before": 30294003, "pct": round((30135600.3 / 30294003.4 - 1) * 100, 2), "status": "defined", "ports": 1600}
    assert doc["cargo"]["countries"][2] == {"iso3": "C02", "ports": 3, "export": {"now": 102, "before": 80, "pct": 27.5, "status": "defined", "ports": 3}, "import": {"now": 50, "before": 100, "pct": -50.0, "status": "defined", "ports": 2}}
    assert doc["unplaced"] == {"ports": ["nowhere"], "ports_n": 1, "chokepoints": []}, "a port the catalogue gives no coordinates for is listed, never placed by guess"
    assert "observations" not in json.dumps(doc) and len(json.dumps(doc)) < 400000


def test_a_comparison_the_source_does_not_define_stays_undefined():
    pw, pc = documents()
    doc = B.build(pw, pc, "now")
    zero = dict(zip(doc["cargo"]["port_cols"], doc["cargo"]["ports"][5]))
    assert zero["imp_pct"] is None and zero["imp_now"] == 0 and zero["imp_before"] == 0 and zero["exp_pct"] is not None
    assert B.cargo_leg({"comparison": {"percent": 12.0, "status": "zero_denominator"}})["pct"] is None
    four = next(x for x in doc["calls"]["ports"] if x["id"] == "port4")
    assert four["yoy"] is None and four["yoy_status"] == "zero_comparison_denominator" and four["vs_preceding"] == round((40.0 / 38.0 - 1) * 100, 2)
    e = entity("x", "Suez Canal", "choke")
    e["current_7d"] = window(40.0, "incomplete")
    assert B.calls_row(e)["now"] is None, "a window with a missing day has no figure"


def test_chokepoints_are_placed_by_name_and_an_unknown_one_is_listed_not_drawn():
    pw, pc = documents(straits=list(B.STRAITS)[:27] + ["Strait of Nowhere"])
    doc = B.build(pw, pc, "now")
    by = {x["name"]: x for x in doc["calls"]["chokepoints"]}
    assert (by["Suez Canal"]["lon"], by["Suez Canal"]["lat"]) == (32.35, 30.6) and by["Suez Canal"]["yoy"] == 25.0 and by["Suez Canal"]["now"] == 40.0 and by["Suez Canal"]["prior_year"] == 32.0
    assert by["Strait of Nowhere"]["lon"] is None and doc["unplaced"]["chokepoints"] == ["Strait of Nowhere"] and doc["counts"]["chokepoints_placed"] == 27
    assert len(B.STRAITS) == 28 and all(-180 <= lon <= 180 and -90 <= lat <= 90 for lon, lat in B.STRAITS.values())
    three = next(x for x in doc["calls"]["ports"] if x["id"] == "port3")
    assert three["name"] == "Port 3" and three["iso3"] == "C03" and three["country"] == "Country 3" and three["lat"] == -57
    n = doc["notices"]
    assert len(n) == B.NOTICES and n[0]["name"] == "E59" and n[0]["to"] is None and n[1]["from"] == "2026-04-28" and n[0]["lon"] == 5.68, "the newest notices first; one with no end date is still open"


def test_nothing_is_published_from_documents_that_are_not_whole():
    for kw, word in (({"n_ports": 900}, "ports could be placed"), ({"n_countries": 40}, "countries"), ({"straits": list(B.STRAITS)[:12]}, "chokepoints")):
        pw, pc = documents(**kw)
        assert word in B.check(B.build(pw, pc, "now")), word
    pw, pc = documents()
    pc["measurement_review"]["source_latest_date"] = None
    pc["latest_data_date"] = None
    assert "names no dates" in B.check(B.build(pw, pc, "now"))


def test_a_whole_run_writes_once_and_the_same_content_writes_nothing():
    pw, pc = documents()
    FAKE.store.clear()
    del FAKE.puts[:]
    FAKE.store[L.CALLS_KEY], FAKE.store[L.CARGO_KEY] = json.dumps(pw).encode(), json.dumps(pc).encode()
    out = L.lambda_handler({}, None)
    assert out["changed"] is True and out["ports"] == 1600 and FAKE.puts == [L.OUT_KEY]
    del FAKE.puts[:]
    again = L.lambda_handler({}, None)
    assert again["changed"] is False and FAKE.puts == [], "the same figures on a later day rewrite nothing"
    pc["measurement_review"]["ports"][0]["legs"]["export"] = leg(5.0, 4.0)
    FAKE.store[L.CARGO_KEY] = json.dumps(pc).encode()
    assert L.lambda_handler({"dry_run": True}, None)["dry_run"] is True and FAKE.puts == []
    assert L.lambda_handler({}, None)["changed"] is True and FAKE.puts == [L.OUT_KEY]
    old = FAKE.store[L.OUT_KEY]
    pw2, pc2 = documents(n_ports=500)
    FAKE.store[L.CALLS_KEY], FAKE.store[L.CARGO_KEY] = json.dumps(pw2).encode(), json.dumps(pc2).encode()
    del FAKE.puts[:]
    try:
        L.lambda_handler({}, None)
        raise AssertionError("published from a document that was not whole")
    except RuntimeError as exc:
        assert "nothing is published" in str(exc)
    assert FAKE.store[L.OUT_KEY] == old and FAKE.puts == []


def test_the_engine_asks_no_provider():
    src = "".join(open(os.path.join(HERE, "..", "source", f), encoding="utf-8").read() for f in ("lambda_function.py", "tm_build.py"))
    for word in ("urllib", "http://", "https://", "socket", "requ" + "ests"):
        assert word not in src, word


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
