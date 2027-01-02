RULES = json.dumps([{"match": "market", "category": "Food"}, {"match": "cafe", "category": "Fun"}, {"match": "MARKETING", "category": "Work"}])
A = 'date,description,amount\n2026-03-09,Green Market,-20.10\n2026-03-10,"Cafe, corner",-4.5\n2026-03-11,Salary,"$2,500.00"\n2026-02-01,Rent,"(1,200.00)"\n2026-03-12,GREEN MARKET,-0.20\n'
B = 'date,description,amount\n2026-01-31,a,-0.10\n2026-01-31,b,-0.20\n\n2026-02-30,ghost,-5\n2026-01-15,c,abc\n2025-12-31,old market,-$3.20\n2026-01-02,Marketing fee,-7\n2026-01-03,cafe,-7\n2026-01-03,refund,0.3\n'


def rep(csv, *a):
    return run("budget.py", "report", "f.csv", "--rules", "r.json", *a, files={"f.csv": csv, "r.json": RULES})


@shown()
def two_months():
    eq(js(rep(A)), {"months": {"2026-02": {"income": 0, "spent": 1200, "net": -1200, "categories": {"Other": 1200}}, "2026-03": {"income": 2500, "spent": 24.8, "net": 2475.2, "categories": {"Food": 20.3, "Fun": 4.5}}}, "skipped": 0}, "the report")


@shown()
def missing_file():
    o = run("budget.py", "report", "no.csv", "--rules", "r.json", files={"r.json": RULES})
    ok(o.code == 2 and o.err.strip(), "a missing file should give exit code 2 and a message on stderr; the code was %d" % o.code)


@hidden()
def cents_skips_and_order():
    d = js(rep(B))
    eq(d["skipped"], 2, "skipped")
    eq(d["months"], {"2025-12": {"income": 0, "spent": 3.2, "net": -3.2, "categories": {"Food": 3.2}}, "2026-01": {"income": .3, "spent": 14.3, "net": -14, "categories": {"Food": 7, "Fun": 7, "Other": .3}}}, "months")
    ok("0.30000000000000004" not in run("budget.py", "report", "f.csv", "--rules", "r.json", files={"f.csv": B, "r.json": "[]"}).out, "sums should be exact to the cent")


@hidden()
def empty_export():
    eq(js(rep("date,description,amount\n")), {"months": {}, "skipped": 0}, "an export without lines")


@shown(2)
def one_month():
    eq(list(js(rep(A, "--month", "2026-02"))["months"]), ["2026-02"], "months with --month 2026-02")


def lim(csv, limits, m):
    return js(run("budget.py", "limits", "f.csv", "--rules", "r.json", "--limits", "l.json", "--month", m, files={"f.csv": csv, "r.json": RULES, "l.json": json.dumps(limits)}))


@shown(2)
def limits():
    eq(lim(A, {"Fun": 4, "Food": 400}, "2026-03"), [{"category": "Fun", "limit": 4, "spent": 4.5, "left": -.5, "over": True}, {"category": "Food", "limit": 400, "spent": 20.3, "left": 379.7, "over": False}], "limits")


@hidden(2)
def limits_edge():
    eq(lim(B, {"Food": 7, "Travel": 10.5}, "2026-01"), [{"category": "Food", "limit": 7, "spent": 7, "left": 0, "over": False}, {"category": "Travel", "limit": 10.5, "spent": 0, "left": 10.5, "over": False}], "limits")
    eq(js(rep(A, "--month", "2030-01"))["months"], {}, "a month without lines")
