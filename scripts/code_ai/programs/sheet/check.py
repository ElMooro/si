def sheet(cells, want, *a, what="the sheet"):
    eq(js(run("sheet.js", "c.json", *a, files={"c.json": json.dumps(cells)})), want, "%s for %s %s" % (what, json.dumps(cells)[:240], " ".join(a)))


def one(f, want, **cells):
    d = js(run("sheet.js", "c.json", files={"c.json": json.dumps({"Z9": f, **cells})}))
    eq(d.get("Z9"), want, "%s with %s" % (f, json.dumps(cells)[:200]))


@shown()
def simple():
    sheet({"A2": "=A1*2", "A1": 5, "B1": "hello", "C1": "=a2+A3-1"}, {"A2": 10, "A1": 5, "B1": "hello", "C1": 9})


@shown()
def order_of_signs():
    one("=-2^2+2*(3-1)^3^1", 12), one("=2^3^2", 512), one("=7-2-1", 4), one("=1<2", True)


@shown()
def functions_and_mistakes():
    one("=SUM(A1:B2, 4)", 10, A1=1, B2=5, A2="x"), one("=IF(A1>1, 1/0, \"small\")", "small", A1=1)
    sheet({"A1": "=B1", "B1": "=A1+1", "C1": "=A1", "D1": "=1/0", "E1": "=D1+1"}, {"A1": "#CYCLE!", "B1": "#CYCLE!", "C1": "#CYCLE!", "D1": "#DIV/0!", "E1": "#DIV/0!"})


@hidden()
def more_mistakes():
    one("=FOO(1)", "#NAME?"), one("=1+", "#ERROR!"), one("=(1", "#ERROR!"), one("=A1+1", "#VALUE!", A1="x"), one("=AVERAGE(A1:A3)", "#DIV/0!"), one("=MIN(A1:A3)", 0), one("=if(1=1,2,Q1)", 2, Q1="=Q1")


@hidden()
def numbers():
    one("=0.1+0.2", .3), one("=AVERAGE(A1:A4)", 2.5, A1=1, A2=2, A3="t", A4=4.5), one("=MAX(A1:C1, 2)-MIN(A1:C1)", 12, A1=-3, B1=9), one("=AA10*2", 8, AA10=4), one("= ( 1 + 2 ) * 3 ", 9), one("=\"a\"<>\"b\"", True), one("=2*-3", -6)


@hidden()
def long_chain():
    c = {"A%d" % i: "=A%d+1" % (i + 1) for i in range(1, 1500)}
    c["A1500"] = 1
    d = js(run("sheet.js", "c.json", files={"c.json": json.dumps(c)}))
    eq(d["A1"], 1500, "A1 at the end of a chain of 1,500 cells")
    f = {"A1": 1, "A2": 1, **{"A%d" % i: "=A%d+A%d" % (i - 1, i - 2) for i in range(3, 71)}}
    eq(js(run("sheet.js", "c.json", files={"c.json": json.dumps(f)}))["A70"], 190392490709135, "A70 in a sheet where every cell adds the two before it")


@shown(2)
def text_and_count():
    one("=\"n: \"&1+2", "n: 3"), one("=\"a\"&(1=1)", "aTRUE"), one("=ROUND(2.345, 1)&\"x\"", "2.3x"), one("=COUNT(A1:A4)", 2, A1=1, A2="t", A4="=1+1")
    one("=SUMIF(A1:A3, \"food\", B1:B3)", 5, A1="Food", A2="Rent", A3="FOOD", B1=2, B2=9, B3=3), one("=SUMIF(A1:A3, \">2\")", 7, A1=1, A2=3, A3=4)


@shown(2)
def set_cells():
    sheet({"A1": 1, "A2": "=A1*2", "B1": 5}, {"A1": 7, "A2": 14}, "--set", "A1=7")


@hidden(2)
def set_more():
    sheet({"A1": 1, "A2": "=A1*2", "B1": 5, "B2": "=B1>3"}, {"B1": 9, "C1": "=x" if False else 11, "D1": "hi"}, "--set", "B1=9", "--set", "C1==A2+B1", "--set", "D1=hi")
    one("=SUMIF(A1:A3, 0)", 0, A1=0, A2=3), one("=SUMIF(A1:A3, \"<>0\", B1:B3)", 4, A1=0, A2=3, A3=-1, B1=9, B2=1, B3=3), one("=\"a\"&\"b\"=\"ab\"", True), one("=ROUND(-1234.5, -2)", -1200), one("=1&2", "12")
