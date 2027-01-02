"""Our own tasks, each with a right answer that the tests of this folder run first (tests/test_own.py): databases, tables of data, web
pages, shell scripts, and code like JustHodl's own. x = exam (never practised), t = trial, p = practice. Exam questions use other
tables, pages and rules than the practice ones, so a good score can't come from remembering an answer."""
import json

S = {"x": "exam", "t": "trial", "p": "practice"}

# ------------------------------------------------------------------ databases
SHOP = """create table customers(id integer primary key, name text, city text, joined text);
insert into customers values(1,'Ana','Troy','2025-01-04'),(2,'Ben','Dothan','2025-02-11'),(3,'Cy','Troy','2025-02-20'),(4,'Dee','Mobile','2025-05-02'),(5,'Eli',null,'2025-06-30');
create table orders(id integer primary key, customer_id integer, day text, status text);
insert into orders values(10,1,'2025-02-01','paid'),(11,1,'2025-03-05','paid'),(12,2,'2025-03-09','cancelled'),(13,3,'2025-03-20','paid'),(14,3,'2025-04-02','open'),(15,1,'2025-04-18','paid'),(16,4,'2025-05-09','paid');
create table items(order_id integer, product text, qty integer, price real);
insert into items values(10,'pen',3,1.5),(10,'ink',1,7.25),(11,'pad',2,4.0),(12,'pen',10,1.5),(13,'ink',2,7.0),(13,'pad',1,4.0),(14,'pen',5,1.4),(15,'desk',1,120.0),(16,'pad',6,3.75),(16,'ink',1,7.5);"""
STAFF = """create table staff(id integer primary key, name text, team text, boss_id integer, pay integer, hired text);
insert into staff values(1,'Rosa','ops',null,150,'2018-03-01'),(2,'Sam','ops',1,90,'2020-07-15'),(3,'Tia','data',1,120,'2019-01-10'),(4,'Uma','data',3,95,'2022-05-05'),(5,'Vic','data',3,95,'2023-02-01'),(6,'Wes','ops',2,60,'2024-08-20'),(7,'Xia','web',1,110,'2021-11-11');
create table leave_days(staff_id integer, day text);
insert into leave_days values(2,'2025-01-02'),(2,'2025-01-03'),(2,'2025-01-06'),(4,'2025-01-03'),(6,'2025-02-10'),(6,'2025-02-11');"""
MKT = """create table stocks(ticker text primary key, name text, sector text);
insert into stocks values('AAA','Alpha','Tech'),('BBB','Beta','Tech'),('CCC','Gamma','Energy'),('DDD','Delta','Energy'),('EEE','Eps','Health'),('SPX','Index',null);
create table prices(ticker text, day text, close real, volume integer);
insert into prices values('AAA','2026-01-02',100,500),('AAA','2026-01-05',104,700),('AAA','2026-01-06',102,650),('AAA','2026-01-07',110,900),
('BBB','2026-01-02',50,300),('BBB','2026-01-05',49,310),('BBB','2026-01-06',48,320),('BBB','2026-01-07',47,330),
('CCC','2026-01-02',20,1000),('CCC','2026-01-05',22,1100),('CCC','2026-01-06',22,900),('CCC','2026-01-07',21,1500),
('DDD','2026-01-02',80,50),('DDD','2026-01-07',88,75),('SPX','2026-01-02',4000,0),('SPX','2026-01-05',4040,0),('SPX','2026-01-06',4030,0),('SPX','2026-01-07',4060,0);
create table trades(id integer primary key, ticker text, side text, qty integer, price real, day text);
insert into trades values(1,'AAA','buy',10,99,'2026-01-02'),(2,'AAA','sell',4,105,'2026-01-05'),(3,'CCC','buy',100,20.5,'2026-01-02'),(4,'CCC','buy',50,22,'2026-01-05'),(5,'BBB','buy',20,50,'2026-01-02'),(6,'BBB','sell',20,47,'2026-01-07');"""
SQL = [
    # practice and trial
    ("p", SHOP, "Give every customer's name and the number of their orders, customers without orders as 0.", "select c.name, count(o.id) from customers c left join orders o on o.customer_id=c.id group by c.id", 0),
    ("p", SHOP, "Give the total money (qty times price) of each paid order: order id, total. Largest total first.", "select o.id, sum(i.qty*i.price) t from orders o join items i on i.order_id=o.id where o.status='paid' group by o.id order by t desc", 1),
    ("p", SHOP, "Give each product and the total quantity sold in paid orders only.", "select i.product, sum(i.qty) from items i join orders o on o.id=i.order_id where o.status='paid' group by i.product", 0),
    ("p", SHOP, "Give the names of customers who never had a paid order.", "select name from customers where id not in (select customer_id from orders where status='paid')", 0),
    ("p", SHOP, "Give the month (as YYYY-MM) and the number of orders in it, oldest month first.", "select substr(day,1,7) m, count(*) from orders group by m order by m", 1),
    ("p", SHOP, "Give the names of the customers who bought more than one different product.", "select c.name from customers c join orders o on o.customer_id=c.id join items i on i.order_id=o.id group by c.id having count(distinct i.product)>1", 0),
    ("p", SHOP, "Give each city and its number of customers; a customer without a city counts under 'unknown'.", "select coalesce(city,'unknown'), count(*) from customers group by 1", 0),
    ("p", SHOP, "For each customer with orders, give the name, the day of the first order and the day of the latest order.", "select c.name, min(o.day), max(o.day) from customers c join orders o on o.customer_id=c.id group by c.id", 0),
    ("p", SHOP, "Give each order id with its day and the number of days since the same customer's order before it (null for the first).", "select id, day, julianday(day)-julianday(lag(day) over(partition by customer_id order by day)) from orders", 0),
    ("p", SHOP, "Give, for each product, the name of the product and its highest price ever charged and its lowest.", "select product, max(price), min(price) from items group by product", 0),
    ("p", STAFF, "Give each person's name and their boss's name (null when they have none).", "select s.name, b.name from staff s left join staff b on b.id=s.boss_id", 0),
    ("p", STAFF, "Give each team, its number of people and its average pay, highest average first.", "select team, count(*), avg(pay) a from staff group by team order by a desc", 1),
    ("p", STAFF, "Give the names of people paid more than the average pay of their own team.", "select name from staff s where pay > (select avg(pay) from staff t where t.team=s.team)", 0),
    ("p", STAFF, "Give name, team and the person's pay rank within the team (1 = highest; equal pay gets the same rank, without gaps).", "select name, team, dense_rank() over(partition by team order by pay desc) from staff", 0),
    ("p", STAFF, "Give the name of everyone who works under Rosa, directly or further down, with their level (1 = directly under her).", "with recursive t(id,l) as (select id,1 from staff where boss_id=1 union all select s.id,l+1 from staff s join t on s.boss_id=t.id) select s.name, t.l from t join staff s on s.id=t.id", 0),
    ("p", STAFF, "Give each person's name and how many leave days they took in January 2025, including people with 0.", "select s.name, count(l.day) from staff s left join leave_days l on l.staff_id=s.id and l.day like '2025-01%' group by s.id", 0),
    ("p", STAFF, "Give the second highest different pay in the company.", "select max(pay) from staff where pay < (select max(pay) from staff)", 0),
    ("p", STAFF, "Give the year of hiring and the number of people hired up to and including that year, oldest year first.", "select y, sum(n) over(order by y) from (select substr(hired,1,4) y, count(*) n from staff group by y) order by y", 1),
    ("p", STAFF, "Give each team with the name and pay of its best paid person; when two are equal take the one hired first.", "select team, name, pay from (select team,name,pay,row_number() over(partition by team order by pay desc, hired) k from staff) where k=1", 0),
    ("t", SHOP, "Give each customer's name with the money spent in paid orders, 0 for those who spent nothing, highest first and then by name.", "select c.name, coalesce(sum(case when o.status='paid' then i.qty*i.price end),0) t from customers c left join orders o on o.customer_id=c.id left join items i on i.order_id=o.id group by c.id order by t desc, c.name", 1),
    ("t", SHOP, "Give the share (0 to 1) of all orders that were cancelled.", "select avg(status='cancelled') from orders", 0),
    ("t", SHOP, "Give each order id with a running total of the money of all orders up to that one, by day.", "select id, sum(t) over(order by day, id) from (select o.id, o.day, sum(i.qty*i.price) t from orders o join items i on i.order_id=o.id group by o.id)", 0),
    ("t", STAFF, "Give the names of people who are a boss of nobody.", "select name from staff where id not in (select boss_id from staff where boss_id is not null)", 0),
    ("t", STAFF, "Give for each boss the name and the total pay of the people directly under them, only when that is above 150.", "select b.name, sum(s.pay) from staff s join staff b on b.id=s.boss_id group by b.id having sum(s.pay)>150", 0),
    ("t", STAFF, "Give the names of people who took leave on two days in a row (calendar days).", "select distinct s.name from leave_days a join leave_days b on a.staff_id=b.staff_id and julianday(b.day)-julianday(a.day)=1 join staff s on s.id=a.staff_id", 0),
    # exam: another database
    ("x", MKT, "Give each ticker with its latest close and the day of it.", "select ticker, close, day from prices p where day=(select max(day) from prices q where q.ticker=p.ticker)", 0),
    ("x", MKT, "Give each ticker's percent change from its first close to its last close, rounded to 2 decimals, best first.", "select ticker, round(100.0*(l-f)/f,2) c from (select distinct ticker, first_value(close) over(partition by ticker order by day) f, first_value(close) over(partition by ticker order by day desc) l from prices) order by c desc", 1),
    ("x", MKT, "Give ticker, day and the change in percent from the close before it (null for the first day), rounded to 2 decimals.", "select ticker, day, round(100.0*(close/lag(close) over(partition by ticker order by day)-1),2) from prices", 0),
    ("x", MKT, "Give the names of stocks that have no prices at all.", "select name from stocks where ticker not in (select ticker from prices)", 0),
    ("x", MKT, "Give each sector and its number of stocks, leaving out rows without a sector, most stocks first and then by sector name.", "select sector, count(*) n from stocks where sector is not null group by sector order by n desc, sector", 1),
    ("x", MKT, "Give the quantity still held of every ticker traded (buys minus sells), leaving out tickers where nothing is held.", "select ticker, sum(case side when 'buy' then qty else -qty end) q from trades group by ticker having q<>0", 0),
    ("x", MKT, "Give the average buy price per share of each ticker, weighted by quantity, rounded to 4 decimals.", "select ticker, round(sum(qty*price)*1.0/sum(qty),4) from trades where side='buy' group by ticker", 0),
    ("x", MKT, "Give, for each day, the ticker with the highest traded volume and that volume.", "select day, ticker, volume from (select *, row_number() over(partition by day order by volume desc) k from prices) where k=1", 0),
    ("x", MKT, "Give ticker and day of every close that was the highest close of that ticker so far (first days count).", "select ticker, day from (select ticker, day, close, max(close) over(partition by ticker order by day) m from prices) where close=m and (ticker,day) not in (select a.ticker,a.day from prices a join prices b on a.ticker=b.ticker and b.day<a.day and b.close>=a.close)", 0),
    ("x", MKT, "Give the tickers whose close fell on every day compared with the day before it.", "select ticker from (select ticker, close-lag(close) over(partition by ticker order by day) d from prices) group by ticker having max(d)<0", 0),
    ("x", MKT, "Give for each stock with prices the name and its average of the last 2 closes.", "select s.name, avg(close) from (select ticker, close, row_number() over(partition by ticker order by day desc) k from prices) p join stocks s using(ticker) where k<=2 group by s.ticker", 0),
    ("x", MKT, "Give the profit made on sells: per ticker, the sum of qty times (sell price minus the average buy price of that ticker), rounded to 2 decimals; only tickers with sells.", "select t.ticker, round(sum(t.qty*(t.price-b.a)),2) from trades t join (select ticker, sum(qty*price)*1.0/sum(qty) a from trades where side='buy' group by ticker) b on b.ticker=t.ticker where t.side='sell' group by t.ticker", 0),
    ("x", MKT, "Give the days on which SPX rose while more than half of the other tickers with a price change that day fell or stayed the same.", "with d as (select ticker, day, close-lag(close) over(partition by ticker order by day) c from prices) select day from d group by day having max(case when ticker='SPX' then c end)>0 and sum(ticker<>'SPX' and c<=0)*2 > sum(ticker<>'SPX' and c is not null)", 0),
    ("x", MKT, "Give each sector with the ticker that has the highest latest close in it.", "select sector, ticker from (select s.sector, p.ticker, row_number() over(partition by s.sector order by p.close desc) k from stocks s join prices p on p.ticker=s.ticker where s.sector is not null and p.day=(select max(day) from prices q where q.ticker=p.ticker)) where k=1", 0),
]


def sql_tasks(rows=None, ids=None):
    for i, (s, db, ask, ref, ordered) in enumerate(rows or SQL):
        yield {"id": ids[i] if ids else "own/sql/%d" % i, "kind": "sql", "lang": "sql", "shelf": S[s], "judge": "sql", "setup": db, "ref": ref, "ordered": ordered, "words": "sql: " + ask,
               "ask": "This SQLite database is given:\n\n```sql\n%s\n```\n%s Write one SQLite query that gives exactly those columns in that order, nothing more. Answer with the query in one code block." % (db, ask), "right": "```sql\n%s\n```" % ref}


# ------------------------------------------------------------------ tables of data (pandas)
SALES = "df = pd.DataFrame({'day': pd.to_datetime(['2025-01-03','2025-01-10','2025-02-02','2025-02-02','2025-03-15','2025-03-20']), 'shop': ['A','B','A','A','B','A'], 'units': [3,5,2,8,None,4], 'price': [2.0,1.5,2.0,1.9,1.5,2.2]})"
TEMP = "df = pd.DataFrame({'city': ['X','X','X','Y','Y','Z'], 'hour': [1,2,3,1,3,2], 'temp': [10.0,12.0,None,20.0,26.0,15.0]})"
PX = "idx = pd.date_range('2026-01-01', periods=8, freq='D')\ndf = pd.DataFrame({'SPX': [100,102,101,105,104,103,108,110.0], 'AAA': [50,49,52,55,None,54,60,63.0], 'BBB': [20,20,19,18,17,18,17,16.0]}, index=idx)"
DATA = [
    ("p", SALES, "the total units per shop as a Series indexed by shop; missing units count as 0", "df.groupby('shop')['units'].sum()"),
    ("p", SALES, "a DataFrame equal to df with an extra last column 'money' = units times price, missing where units is missing", "df.assign(money=df['units'] * df['price'])"),
    ("p", SALES, "the rows whose units are not missing, sorted by units from high to low, with a fresh index from 0", "df.dropna(subset=['units']).sort_values('units', ascending=False).reset_index(drop=True)"),
    ("p", SALES, "a Series of total units per calendar month, indexed by text such as '2025-01'", "df.groupby(df['day'].dt.strftime('%Y-%m'))['units'].sum()"),
    ("p", SALES, "a table with one row per shop and one column per calendar month number (1, 2, 3) holding total units, 0 where nothing was sold", "df.pivot_table(index='shop', columns=df['day'].dt.month, values='units', aggfunc='sum', fill_value=0).reindex(columns=[1,2,3], fill_value=0)"),
    ("p", SALES, "the average price weighted by units over the rows where units is known, as a float", "float((df['units']*df['price']).sum()/df['units'].sum())"),
    ("p", TEMP, "the rows with the highest temp of each city, sorted by city, with a fresh index from 0", "df.loc[df.groupby('city')['temp'].idxmax()].sort_values('city').reset_index(drop=True)"),
    ("p", TEMP, "a Series the same length as df where each temp has the mean of its own city taken away; missing stays missing", "df['temp'] - df.groupby('city')['temp'].transform('mean')"),
    ("p", TEMP, "df with each missing temp replaced by the last known temp of the same city", "df.assign(temp=df.groupby('city')['temp'].ffill())"),
    ("p", TEMP, "a dictionary from city to the number of known temps", "{k: int(v) for k, v in df.groupby('city')['temp'].count().items()}"),
    ("p", TEMP, "a table with city as rows and hour as columns holding temp, missing where there is none", "df.pivot(index='city', columns='hour', values='temp')"),
    ("t", SALES, "the running total of units by day within each shop, as a Series aligned with df's index, missing units counted as 0", "df.sort_values('day', kind='stable').assign(u=lambda x: x['units'].fillna(0)).groupby('shop')['u'].cumsum().reindex(df.index)"),
    ("t", SALES, "the share of each shop in all units as a Series indexed by shop, adding up to 1", "df.groupby('shop')['units'].sum() / df['units'].sum()"),
    ("t", SALES, "the days between each row and the row before it as a Series of floats, missing for the first", "df['day'].diff().dt.days.astype(float)"),
    ("t", TEMP, "the names of cities whose known temps are all 15 or more, as a sorted list", "sorted(c for c, g in df.groupby('city') if (g['temp'].dropna() >= 15).all())"),
    ("t", TEMP, "the rank of each temp from hottest (1) down over the whole table, missing stays missing, as a Series", "df['temp'].rank(ascending=False)"),
    ("x", PX, "the percent change of each column from the day before, times 100, rounded to 2 decimals, without filling missing values first", "(df.pct_change(fill_method=None)*100).round(2)"),
    ("x", PX, "the worst fall from a previous high of column 'SPX', as a negative fraction (for example -0.05)", "float((df['SPX']/df['SPX'].cummax()-1).min())"),
    ("x", PX, "a Series indexed by column name with the total return from the first to the last row, sorted from best to worst", "(df.iloc[-1]/df.iloc[0]-1).sort_values(ascending=False)"),
    ("x", PX, "the 3-row moving average of 'BBB' as a Series, missing until three values exist", "df['BBB'].rolling(3).mean()"),
    ("x", PX, "a DataFrame with every column divided by its first value and multiplied by 100", "df/df.iloc[0]*100"),
    ("x", PX, "the relative strength of 'AAA' against 'SPX' (AAA divided by SPX), with AAA's missing value first filled by its last known value, as a Series", "df['AAA'].ffill()/df['SPX']"),
    ("x", PX, "the dates (as a list of text 'YYYY-MM-DD') on which 'SPX' closed at a new high above every earlier close, leaving out the first day", "[d.strftime('%Y-%m-%d') for d, a, b in zip(df.index, df['SPX'], df['SPX'].cummax().shift()) if a > b]"),
    ("x", PX, "the correlation between the daily percent changes of 'SPX' and 'BBB', as a float", "float(df['SPX'].pct_change().corr(df['BBB'].pct_change()))"),
    ("x", PX, "the longest run of days in a row on which 'BBB' fell, as an int", "max(len(x) for x in ''.join('1' if v < 0 else '0' for v in df['BBB'].diff()).split('0'))"),
    ("x", PX, "a long table with the columns 'day', 'ticker', 'close', one row per day and ticker, missing closes left out, sorted by ticker and then day, with a fresh index from 0", "df.rename_axis('day').reset_index().melt(id_vars='day', var_name='ticker', value_name='close').dropna().sort_values(['ticker','day']).reset_index(drop=True)"),
    ("x", PX, "a DataFrame of the last value of each column in each calendar week (weeks ending on Sunday)", "df.resample('W').last()"),
    ("x", PX, "the z-score of the last 'SPX' value against all its values (value minus mean, divided by the sample standard deviation), as a float", "float((df['SPX'].iloc[-1]-df['SPX'].mean())/df['SPX'].std())"),
]
PD_TEST = '''
import json
%s
def _ref(df):
    return %s
def _n(x):
    if isinstance(x, pd.DataFrame): return ["frame", [str(c) for c in x.columns], [str(i)[:10] for i in x.index], [[_n(v) for v in r] for r in x.astype(object).values.tolist()]]
    if isinstance(x, pd.Series): return ["series", [str(i)[:10] for i in x.index], [_n(v) for v in x.tolist()]]
    if isinstance(x, dict): return {str(k): _n(v) for k, v in x.items()}
    if isinstance(x, (list, tuple)): return [_n(v) for v in x]
    if x is None or (not isinstance(x, str) and pd.isna(x)): return None
    if isinstance(x, bool) or isinstance(x, str): return x
    if isinstance(x, pd.Timestamp): return str(x)[:10]
    return round(float(x), 6)
_w, _g = _n(_ref(df.copy())), _n(solve(df.copy()))
if _w != _g: raise SystemExit("solve(df) should give\\n%%s\\nbut gave\\n%%s" %% (str(_w)[:330], str(_g)[:330]))
'''


def data_tasks(rows=None, ids=None):
    for i, (s, make, ask, ref) in enumerate(rows or DATA):
        yield {"id": ids[i] if ids else "own/data/%d" % i, "kind": "data", "lang": "python", "shelf": S[s], "entry": "solve", "stub": "", "whole": 1, "seconds": 25, "words": "pandas: " + ask, "test": "import pandas as pd\nimport numpy as np\n" + PD_TEST % (make, ref),
               "ask": "With pandas, write a Python function `solve(df)` that returns %s. The table looks like this:\n\n```python\nimport pandas as pd\n%s\n```\nGive the function with its imports in one code block, nothing else." % (ask, make), "right": "```python\nimport pandas as pd\ndef solve(df):\n    return %s\n```" % ref}


# ------------------------------------------------------------------ web pages
WEB = [
    ("p", "a counter: a button with id `add` and a number in an element with id `n` that starts at 0 and goes up by one on each press",
     "ok(txt($('#n'))==='0','#n should start at 0');$('#add').click();$('#add').click();await wait(20);ok(txt($('#n'))==='2','after two presses #n should be 2')",
     "<span id=n>0</span><button id=add>+</button><script>let n=0;document.getElementById('add').onclick=()=>{document.getElementById('n').textContent=++n}</script>"),
    ("p", "a text box with id `q` above a list `<ul id=\"list\">` of the fruits Apple, Banana, Cherry, Blackberry; typing hides (display none) the items that don't contain the text, ignoring capitals",
     "ok($$('#list li').length===4,'the list needs 4 items');type($('#q'),'b');await wait(20);let v=$$('#list li').filter(e=>getComputedStyle(e).display!=='none').map(txt);ok(v.join()==='Banana,Blackberry','typing b should leave Banana and Blackberry, not '+v)",
     "<input id=q><ul id=list><li>Apple</li><li>Banana</li><li>Cherry</li><li>Blackberry</li></ul><script>q.oninput=()=>document.querySelectorAll('#list li').forEach(e=>e.style.display=e.textContent.toLowerCase().includes(q.value.toLowerCase())?'':'none')</script>"),
    ("p", "a to-do list: a text box with id `t`, a button with id `go` and an empty `<ul id=\"todo\">`; pressing the button adds the text as an item and empties the box, but blank text adds nothing",
     "type($('#t'),'milk');$('#go').click();await wait(20);ok($$('#todo li').length===1&&txt($('#todo li')).includes('milk'),'milk should be in the list');ok($('#t').value==='','the box should be empty again');type($('#t'),'   ');$('#go').click();await wait(20);ok($$('#todo li').length===1,'blank text should add nothing')",
     "<input id=t><button id=go>Add</button><ul id=todo></ul><script>go.onclick=()=>{const v=t.value.trim();if(!v)return;const e=document.createElement('li');e.textContent=v;todo.append(e);t.value=''}</script>"),
    ("p", "two boxes with class `box` inside a div with id `row` that stand side by side on a wide screen, using flex or grid",
     "let b=$$('#row .box').map(e=>e.getBoundingClientRect());ok(b.length===2,'two .box needed');ok(Math.abs(b[0].top-b[1].top)<2&&b[1].left>=b[0].right-1,'the boxes should stand side by side')",
     "<style>#row{display:flex;gap:8px}.box{flex:1;height:60px}</style><div id=row><div class=box>a</div><div class=box>b</div></div>"),
    ("p", "tabs: three buttons with class `tab` and three panels with class `panel`; only the first panel shows at the start, and pressing a button shows its panel and hides the others",
     "let s=()=>$$('.panel').map(e=>getComputedStyle(e).display!=='none'?1:0).join('');ok(s()==='100','only the first panel should show, got '+s());$$('.tab')[2].click();await wait(20);ok(s()==='001','the third tab should show the third panel only, got '+s())",
     "<button class=tab>1</button><button class=tab>2</button><button class=tab>3</button><div class=panel>a</div><div class=panel hidden>b</div><div class=panel hidden>c</div><script>const P=document.querySelectorAll('.panel');document.querySelectorAll('.tab').forEach((b,i)=>b.onclick=()=>P.forEach((p,j)=>p.hidden=i!==j))</script>"),
    ("p", "a form with id `f`, an e-mail box with id `mail` and an element with id `msg`; sending the form never leaves the page and writes 'Thanks' in #msg when the address holds an @, else 'Check the address'",
     "let go=()=>$('#f').dispatchEvent(new Event('submit',{bubbles:true,cancelable:true}));type($('#mail'),'abc');let r=go();await wait(20);ok(r===false,'the form should not leave the page');ok(txt($('#msg'))==='Check the address','a wrong address should be refused');type($('#mail'),'a@b.co');go();await wait(20);ok(txt($('#msg'))==='Thanks','a good address should give Thanks')",
     "<form id=f novalidate><input id=mail><button>Send</button></form><p id=msg></p><script>f.onsubmit=e=>{e.preventDefault();msg.textContent=mail.value.includes('@')?'Thanks':'Check the address'}</script>"),
    ("p", "a table with id `t`, a header row in thead and the rows Bob 30, Ann 25, Cy 41 (columns Name and Age) in tbody; pressing the Age header sorts the rows from young to old, pressing again turns the order around",
     "let v=()=>$$('#t tbody tr').map(r=>txt(r.cells[0])).join();let H=$$('#t thead th')[1];H.click();await wait(20);ok(v()==='Ann,Bob,Cy','first press: Ann,Bob,Cy, got '+v());H.click();await wait(20);ok(v()==='Cy,Bob,Ann','second press: Cy,Bob,Ann, got '+v())",
     "<table id=t><thead><tr><th>Name</th><th>Age</th></tr></thead><tbody><tr><td>Bob</td><td>30</td></tr><tr><td>Ann</td><td>25</td></tr><tr><td>Cy</td><td>41</td></tr></tbody></table><script>let up=false;t.tHead.rows[0].cells[1].onclick=()=>{up=!up;const b=t.tBodies[0];[...b.rows].sort((x,y)=>(x.cells[1].textContent-y.cells[1].textContent)*(up?1:-1)).forEach(r=>b.append(r))}</script>"),
    ("p", "a page that draws, with JavaScript from the array [4, 8, 2], an SVG with id `c` holding one `<rect>` per number whose heights are in the same proportions as the numbers",
     "let r=$$('#c rect').map(e=>+e.getAttribute('height'));ok(r.length===3,'three rect needed');ok(Math.abs(r[1]/r[0]-2)<.01&&Math.abs(r[0]/r[2]-2)<.01,'heights should go 4 : 8 : 2, got '+r)",
     "<svg id=c width=100 height=100></svg><script>[4,8,2].forEach((v,i)=>{const r=document.createElementNS('http://www.w3.org/2000/svg','rect');r.setAttribute('x',i*30);r.setAttribute('width',20);r.setAttribute('height',v*10);r.setAttribute('y',100-v*10);c.append(r)})</script>"),
    ("t", "a button with id `theme` that switches the class `dark` on the body on and off, and its own text between 'Dark' (at the start) and 'Light'",
     "let b=$('#theme'),B=document.body;ok(txt(b)==='Dark'&&!B.classList.contains('dark'),'it should start light with the text Dark');b.click();await wait(20);ok(B.classList.contains('dark')&&txt(b)==='Light','one press should set dark and the text Light');b.click();await wait(20);ok(!B.classList.contains('dark')&&txt(b)==='Dark','two presses should go back')",
     "<button id=theme>Dark</button><script>theme.onclick=()=>{theme.textContent=document.body.classList.toggle('dark')?'Light':'Dark'}</script>"),
    ("t", "a number box with id `c` for degrees Celsius and an element with id `f` that always shows the same heat in Fahrenheit with one decimal, such as 77.0 for 25, and nothing when the box is empty",
     "type($('#c'),'25');await wait(20);ok(txt($('#f'))==='77.0','25 should give 77.0, got '+txt($('#f')));type($('#c'),'');await wait(20);ok(txt($('#f'))==='','an empty box should show nothing')",
     "<input id=c type=number><b id=f></b><script>c.oninput=()=>{f.textContent=c.value===''?'':(c.value*9/5+32).toFixed(1)}</script>"),
    ("t", "a menu `<nav id=\"m\">` with four links that stand in one row on a wide screen and one under the other when the screen is narrower than 600 pixels", 
     "let b=$$('#m a').map(e=>e.getBoundingClientRect());ok(b.length===4,'four links needed');ok(b[1].top>=b[0].bottom-1&&b[3].top>=b[2].bottom-1,'on a narrow screen the links should be one under the other')",
     "<meta name=viewport content='width=device-width'><style>#m{display:flex}@media(max-width:599px){#m{flex-direction:column}}</style><nav id=m><a href=#>a</a><a href=#>b</a><a href=#>c</a><a href=#>d</a></nav>"),
    ("t", "a star rating: five buttons with class `s` inside a div with id `r`; pressing the third gives the first three the class `on` and no others, and writes '3 of 5' in an element with id `out`",
     "$$('#r .s')[2].click();await wait(20);ok($$('#r .s').map(e=>e.classList.contains('on')?1:0).join('')==='11100','the first three should be on');ok(txt($('#out'))==='3 of 5','#out should say 3 of 5');$$('#r .s')[0].click();await wait(20);ok($$('#r .s.on').length===1,'pressing the first should leave one on')",
     "<div id=r><button class=s>1</button><button class=s>2</button><button class=s>3</button><button class=s>4</button><button class=s>5</button></div><p id=out></p><script>const A=[...document.querySelectorAll('.s')];A.forEach((b,i)=>b.onclick=()=>{A.forEach((x,j)=>x.classList.toggle('on',j<=i));out.textContent=(i+1)+' of 5'})</script>"),
    ("x", "a watchlist: a box with id `sym`, a button with id `add` and an empty `<ul id=\"wl\">`; pressing adds the ticker in capitals without spaces around it, never twice, and each item has a button with class `x` that removes it",
     "for(const s of [' nvda ','msft','NVDA']){type($('#sym'),s);$('#add').click();await wait(10)}let L=()=>$$('#wl li');ok(L().length===2,'NVDA twice should give one row; rows: '+L().length);ok(txt(L()[0]).startsWith('NVDA'),'the first row should read NVDA');L()[0].querySelector('.x').click();await wait(20);ok(L().length===1&&txt(L()[0]).startsWith('MSFT'),'removing NVDA should leave MSFT')",
     "<input id=sym><button id=add>+</button><ul id=wl></ul><script>const have=new Set;add.onclick=()=>{const s=sym.value.trim().toUpperCase();if(!s||have.has(s))return;have.add(s);const e=document.createElement('li');e.textContent=s+' ';const b=document.createElement('button');b.className='x';b.textContent='x';b.onclick=()=>{have.delete(s);e.remove()};e.append(b);wl.append(e)}</script>"),
    ("x", "a table with id `p` drawn by JavaScript from `[{t:'SPY',c:1.2},{t:'QQQ',c:-0.8},{t:'IWM',c:0}]`: one tbody row each with the ticker and the change with sign and two decimals plus % (+1.20%, -0.80%, 0.00%); rises have the class `up`, falls `down`, and zero neither, on the change's cell",
     "let R=$$('#p tbody tr');ok(R.length===3,'three rows needed');let c=R.map(r=>txt(r.cells[1]));ok(c.join()==='+1.20%,-0.80%,0.00%','changes should read +1.20%,-0.80%,0.00%, got '+c);ok(R[0].cells[1].classList.contains('up')&&R[1].cells[1].classList.contains('down')&&!R[2].cells[1].className.match(/up|down/),'classes up, down and none')",
     "<table id=p><tbody></tbody></table><script>[{t:'SPY',c:1.2},{t:'QQQ',c:-0.8},{t:'IWM',c:0}].forEach(d=>{const r=document.querySelector('#p tbody').insertRow();r.insertCell().textContent=d.t;const c=r.insertCell();c.textContent=(d.c>0?'+':'')+d.c.toFixed(2)+'%';if(d.c>0)c.className='up';if(d.c<0)c.className='down'})</script>"),
    ("x", "a page that never scrolls sideways on a phone although it holds a table with id `wide` of 12 columns: the table scrolls inside its own wrapper with id `box`", 
     "ok($('#wide').rows[0].cells.length>=12,'the table needs 12 columns');ok(document.documentElement.scrollWidth<=innerWidth+1,'the page itself scrolls sideways: '+document.documentElement.scrollWidth+' over '+innerWidth);let o=getComputedStyle($('#box')).overflowX;ok(o==='auto'||o==='scroll','#box should scroll');ok($('#box').scrollWidth>$('#box').clientWidth,'the table should be wider than its box')",
     "<meta name=viewport content='width=device-width'><style>#box{overflow-x:auto}td{min-width:90px}</style><div id=box><table id=wide></table></div><script>const r=wide.insertRow();for(let i=0;i<12;i++)r.insertCell().textContent='col '+i</script>"),
    ("x", "a line chart: from the array [100, 104, 101, 110] JavaScript draws an SVG with id `ch` (viewBox 0 0 300 100) with one `<polyline>` of four points, spread evenly from the left edge to the right edge; the highest number is nearest the top and the lowest nearest the bottom",
     "let P=$('#ch polyline').getAttribute('points').trim().split(/[\\s,]+/).map(Number);ok(P.length===8,'four points needed');let x=[P[0],P[2],P[4],P[6]],y=[P[1],P[3],P[5],P[7]];ok(Math.abs((x[1]-x[0])-(x[3]-x[2]))<1&&x[3]>x[0]+200,'points should be spread evenly');ok(Math.min(...y)===y[3]&&Math.max(...y)===y[0]&&y[1]<y[2],'110 should be highest and 100 lowest on the screen, y: '+y);ok(Math.min(...y)>=0&&Math.max(...y)<=100,'inside the picture')",
     "<svg id=ch viewBox='0 0 300 100'></svg><script>const a=[100,104,101,110],lo=Math.min(...a),hi=Math.max(...a);const p=document.createElementNS('http://www.w3.org/2000/svg','polyline');p.setAttribute('points',a.map((v,i)=>i*100+','+(95-(v-lo)/(hi-lo)*90)).join(' '));p.setAttribute('fill','none');p.setAttribute('stroke','blue');ch.append(p)</script>"),
    ("x", "a tooltip: a word with id `w` and an element with id `tip` that is hidden (display none) at the start, shows on mouseenter over the word and hides again on mouseleave",
     "let t=()=>getComputedStyle($('#tip')).display;ok(t()==='none','hidden at the start');$('#w').dispatchEvent(new MouseEvent('mouseenter'));await wait(20);ok(t()!=='none','it should show on mouseenter');$('#w').dispatchEvent(new MouseEvent('mouseleave'));await wait(20);ok(t()==='none','it should hide on mouseleave')",
     "<style>#tip{display:none}</style><span id=w>beta</span><span id=tip>moves with the market</span><script>w.addEventListener('mouseenter',()=>tip.style.display='block');w.addEventListener('mouseleave',()=>tip.style.display='none')</script>"),
    ("x", "a page that remembers: a select with id `r` with the values 1M, 6M and 1Y; the choice is kept in localStorage under the name `range` when it changes, and an element with id `now` shows the chosen value, also at the start",
     "ok(txt($('#now'))===$('#r').value,'#now should show the value at the start');let s=$('#r');s.value='1Y';s.dispatchEvent(new Event('change',{bubbles:true}));await wait(20);ok(localStorage.getItem('range')==='1Y','localStorage range should be 1Y');ok(txt($('#now'))==='1Y','#now should say 1Y')",
     "<select id=r><option>1M<option>6M<option>1Y</select><b id=now></b><script>r.value=localStorage.getItem('range')||'1M';now.textContent=r.value;r.onchange=()=>{localStorage.setItem('range',r.value);now.textContent=r.value}</script>"),
    ("x", "a dialog: a button with id `open`, a box with id `dlg` that is hidden at the start; the button shows it, and both a button with id `close` inside it and the Escape key hide it",
     "let v=()=>{let e=$('#dlg'),c=getComputedStyle(e);return c.display!=='none'&&c.visibility!=='hidden'};ok(!v(),'hidden at the start');$('#open').click();await wait(20);ok(v(),'the button should show it');$('#close').click();await wait(20);ok(!v(),'close should hide it');$('#open').click();await wait(20);document.dispatchEvent(new KeyboardEvent('keydown',{key:'Escape',bubbles:true}));await wait(20);ok(!v(),'Escape should hide it')",
     "<button id=open>o</button><div id=dlg hidden>hi<button id=close>c</button></div><script>const D=document.getElementById('dlg');document.getElementById('open').onclick=()=>D.hidden=false;document.getElementById('close').onclick=()=>D.hidden=true;document.addEventListener('keydown',e=>{if(e.key==='Escape')D.hidden=true})</script>"),
    ("x", "filter chips: buttons with class `chip` and data-s of all, tech and energy, and a list with id `st` of the items AAA (data-s tech), BBB (tech), CCC (energy); a chip shows only its items (all shows every one) and only the pressed chip has the class `on`; at the start `all` is on",
     "let v=()=>$$('#st li').filter(e=>getComputedStyle(e).display!=='none').map(txt).join();let C=s=>$('.chip[data-s='+s+']');ok(C('all').classList.contains('on')&&v()==='AAA,BBB,CCC','all at the start');C('energy').click();await wait(20);ok(v()==='CCC','energy should leave CCC, got '+v());ok($$('.chip.on').length===1&&C('energy').classList.contains('on'),'only the pressed chip is on');C('all').click();await wait(20);ok(v()==='AAA,BBB,CCC','all should bring every item back')",
     "<button class='chip on' data-s=all>All</button><button class=chip data-s=tech>Tech</button><button class=chip data-s=energy>Energy</button><ul id=st><li data-s=tech>AAA</li><li data-s=tech>BBB</li><li data-s=energy>CCC</li></ul><script>const C=document.querySelectorAll('.chip');C.forEach(b=>b.onclick=()=>{C.forEach(x=>x.classList.toggle('on',x===b));document.querySelectorAll('#st li').forEach(e=>e.style.display=b.dataset.s==='all'||e.dataset.s===b.dataset.s?'':'none')})</script>"),
    ("x", "a countdown: an element with id `left` starts at 3 and goes down by one each second to 0, then an element with id `done` says 'Market open' and the count stays at 0",
     "ok(txt($('#left'))==='3','it should start at 3');await wait(1500);ok(txt($('#left'))==='2','after a second and a half it should be 2, got '+txt($('#left')));await wait(2700);ok(txt($('#left'))==='0'&&txt($('#done'))==='Market open','after 3 seconds: 0 and Market open')",
     "<b id=left>3</b><p id=done></p><script>const E=document.getElementById('left');let n=3;const k=setInterval(()=>{n--;E.textContent=n;if(n===0){clearInterval(k);document.getElementById('done').textContent='Market open'}},1000)</script>"),
    ("x", "text safety: a box with id `note`, a button with id `save` and a div with id `out`; pressing puts exactly what was typed into #out as text, so that typed HTML such as <b>x</b> is shown and never becomes an element, and line breaks are kept as separate lines (`note` is a textarea)",
     "type($('#note'),'<b>x</b>\\nsecond');$('#save').click();await wait(20);ok(!$('#out b'),'typed HTML became an element');ok($('#out').textContent.includes('<b>x</b>'),'the typed text should show as it was typed');ok(($('#out').innerText||'').split('\\n').filter(Boolean).length===2,'two lines should show')",
     "<textarea id=note></textarea><button id=save>s</button><div id=out style='white-space:pre-wrap'></div><script>save.onclick=()=>{document.getElementById('out').textContent=note.value}</script>"),
]


def web_tasks(rows=None, ids=None):
    for i, (s, ask, test, right) in enumerate(rows or WEB):
        small = "phone" in ask or "narrower" in ask
        yield {"id": ids[i] if ids else "own/web/%d" % i, "kind": "web", "lang": "html", "shelf": S[s], "judge": "web", "test": test, "size": "500,800" if small else "1200,800", "words": "web page: " + ask,
               "ask": "Write one complete HTML page, with its CSS and JavaScript inside it and nothing from the internet, that is %s. Answer with the whole page in one code block." % ask, "right": "```html\n<!DOCTYPE html><html><head><title>t</title></head><body>%s</body></html>\n```" % right}


# ------------------------------------------------------------------ shell scripts
LOG = "2026-01-05 09:00:01 INFO start\n2026-01-05 09:00:04 ERROR db timeout\n2026-01-05 09:01:00 WARN slow 230\n2026-01-06 10:00:00 ERROR disk full\n2026-01-06 10:05:00 ERROR db timeout\n2026-01-06 11:00:00 INFO stop\n"
CSV = "ticker,sector,close\nAAA,Tech,110\nBBB,Tech,47\nCCC,Energy,21\nDDD,Energy,88\nEEE,Health,60\n"
ENVF = "# settings\nHOST=example.org\nPORT=8080\n\nDEBUG=\nNAME=desk\n"
SHELL = [
    ("p", {"app.log": LOG}, "prints how many lines of app.log contain ERROR", "grep -c ERROR app.log"),
    ("p", {"app.log": LOG}, "prints each level (the third word) of app.log with its count as `LEVEL COUNT`, the most frequent first, ties by name", "awk '{c[$3]++} END{for(k in c)print k,c[k]}' app.log | sort -k2,2nr -k1,1"),
    ("p", {"app.log": LOG}, "prints the different dates in app.log, one per line, oldest first", "cut -d' ' -f1 app.log | sort -u"),
    ("p", {"app.log": LOG}, "prints the last ERROR line of app.log without its first two words", "grep ERROR app.log | tail -1 | cut -d' ' -f3-"),
    ("p", {"p.csv": CSV}, "prints the tickers in p.csv whose close is above 50, one per line in the order of the file; the first line is a header", "awk -F, 'NR>1&&$3>50{print $1}' p.csv"),
    ("p", {"p.csv": CSV}, "prints each sector of p.csv and the sum of its closes as `sector sum`, sorted by sector; the first line is a header", "awk -F, 'NR>1{s[$2]+=$3} END{for(k in s)print k,s[k]}' p.csv | sort"),
    ("p", {"a.txt": "one\ntwo\n", "b.txt": "three\n", "c.md": "x\n"}, "prints the name and the number of lines of every .txt file in this folder as `name lines`, sorted by name", "for f in *.txt; do echo \"$f $(wc -l < \"$f\")\"; done"),
    ("p", {"names.txt": "  Ana \nBEN\n\nana\n"}, "prints the names in names.txt in small letters without spaces around them, without blank lines and without repeats, sorted", "sed 's/^ *//;s/ *$//' names.txt | grep -v '^$' | tr A-Z a-z | sort -u"),
    ("t", {"app.log": LOG}, "prints, for each date in app.log, the date and its number of ERROR lines as `date count`, oldest first", "awk '$3==\"ERROR\"{c[$1]++} END{for(k in c)print k,c[k]}' app.log | sort"),
    ("t", {"p.csv": CSV}, "prints the average close in p.csv with two decimals; the first line is a header", "awk -F, 'NR>1{s+=$3;n++} END{printf \"%.2f\\n\",s/n}' p.csv"),
    ("t", {"a b.txt": "1\n", "c.txt": "2\n"}, "renames every .txt file in this folder to end in .bak instead, also names with spaces, and then prints all file names that end in .bak, sorted", "for f in *.txt; do mv \"$f\" \"${f%.txt}.bak\"; done; ls -1 *.bak"),
    ("x", {"set.env": ENVF}, "prints the value of PORT in set.env", "sed -n 's/^PORT=//p' set.env"),
    ("x", {"set.env": ENVF}, "prints the names of the settings in set.env that have an empty value, one per line; lines that start with # and blank lines are no settings", "awk -F= '!/^#/&&NF&&$2==\"\"{print $1}' set.env"),
    ("x", {"q.txt": "AAA 10\nBBB x\nCCC 7\nAAA 5\n"}, "adds up the numbers per name in q.txt, skips lines whose second word is not a whole number, and prints `name sum` sorted by name", "awk '$2~/^-?[0-9]+$/{s[$1]+=$2} END{for(k in s)print k,s[k]}' q.txt | sort"),
    ("x", {"old.txt": "a\nb\nc\n", "new.txt": "b\nc\nd\ne\n"}, "prints the lines that are in new.txt but not in old.txt, sorted", "sort old.txt > o.tmp; sort new.txt | comm -13 o.tmp -"),
    ("x", {"r.txt": "id=7 status=200 ms=12\nid=8 status=500 ms=340\nid=9 status=200 ms=95\n"}, "prints the id of the line in r.txt with the highest ms value, only the number", "sed 's/.*id=\\([0-9]*\\).*ms=\\([0-9]*\\).*/\\2 \\1/' r.txt | sort -n | tail -1 | cut -d' ' -f2"),
    ("x", {"d/one.json": "{}\n", "d/two.json": "{\"a\": 1}\n", "d/three.txt": "\n"}, "prints how many files whose name ends in .json there are anywhere under the folder d", "find d -name '*.json' -type f | wc -l"),
    ("x", {"w.txt": "buy low sell high\nbuy the dip\n"}, "prints the most frequent word in w.txt and its count as `word count`", "tr -s ' ' '\\n' < w.txt | sort | uniq -c | sort -nr | head -1 | awk '{print $2,$1}'"),
    ("x", {"n.txt": "3\n9\n4\n1\n7\n"}, "prints the middle value (median) of the five numbers in n.txt", "sort -n n.txt | sed -n 3p"),
    ("x", {}, "prints the numbers from 1 to 15, one per line, but 'Fizz' for multiples of 3, 'Buzz' for multiples of 5 and 'FizzBuzz' for multiples of both", "for i in $(seq 15); do if ((i%15==0)); then echo FizzBuzz; elif ((i%3==0)); then echo Fizz; elif ((i%5==0)); then echo Buzz; else echo $i; fi; done"),
    ("x", {"t.txt": "2026-03-01 5\n2026-01-15 2\n2026-01-20 4\n2025-12-31 9\n"}, "prints the total of the second column of t.txt for January 2026 only", "awk '/^2026-01-/{s+=$2} END{print s+0}' t.txt"),
]


def shell_tasks(rows=None, ids=None):
    for i, (s, files, ask, ref) in enumerate(rows or SHELL):
        show = "".join("\nFile %s:\n```\n%s```\n" % (n, t) for n, t in files.items())
        yield {"id": ids[i] if ids else "own/shell/%d" % i, "kind": "shell", "lang": "bash", "shelf": S[s], "judge": "shell", "files": files, "ref": ref, "words": "shell: " + ask,
               "ask": "Write a Bash script that %s. It runs in the folder that holds the files.%s\nUse only common tools (awk, sed, sort, grep and the like). Answer with the script in one code block." % (ask, show), "right": "```bash\n%s\n```" % ref}


# ------------------------------------------------------------------ code like JustHodl's own (exam rules differ from the practice rules)
JH = [
    ("p", "python", "yoy(points): points is a list of (date 'YYYY-MM-DD', value) sorted by date, monthly. Return a list of (date, percent change from the point exactly 12 positions before, rounded to 2 decimals), leaving out points without one and points whose older value is 0 or None.",
     "def yoy(points):\n    out = []\n    for i in range(12, len(points)):\n        a, b = points[i-12][1], points[i][1]\n        if a and b is not None:\n            out.append((points[i][0], round((b/a-1)*100, 2)))\n    return out",
     "P=[('2025-%02d-01'%m,100+m) for m in range(1,13)]+[('2026-01-01',111.1),('2026-02-01',None)]\nassert yoy(P)==[('2026-01-01',10.0)]\nassert yoy(P[:12])==[]\nassert yoy([('d',0)]*12+[('e',5)])==[]"),
    ("p", "python", "leaders_first(rows): rows is a list of dicts with 'ticker' and 'cap' (market value, may be None). Return a new list with SPY first when it is there, then the others by cap from large to small; rows without a cap come last in their old order.",
     "def leaders_first(rows):\n    spy = [r for r in rows if r['ticker'] == 'SPY']\n    a = sorted((r for r in rows if r['ticker'] != 'SPY' and r.get('cap') is not None), key=lambda r: -r['cap'])\n    b = [r for r in rows if r['ticker'] != 'SPY' and r.get('cap') is None]\n    return spy + a + b",
     "R=[dict(ticker='A',cap=5),dict(ticker='B',cap=None),dict(ticker='C',cap=9),dict(ticker='SPY',cap=None),dict(ticker='D',cap=None)]\nassert [r['ticker'] for r in leaders_first(R)]==['SPY','C','A','B','D']\nassert [r['ticker'] for r in R][0]=='A'\nassert leaders_first([])==[]"),
    ("p", "python", "merge_days(old, new): both are dicts from a date text to a number. Return a dict with every date of both, the new number winning, None in new never replacing an old number, and keys in date order.",
     "def merge_days(old, new):\n    d = dict(old)\n    for k, v in new.items():\n        if v is not None or k not in d:\n            d[k] = v\n    return {k: d[k] for k in sorted(d)}",
     "assert list(merge_days({'2026-01-02':1,'2026-01-01':2},{'2026-01-02':5,'2025-12-31':7}).items())==[('2025-12-31',7),('2026-01-01',2),('2026-01-02',5)]\nassert merge_days({'a':1},{'a':None})=={'a':1}\no={'b':1}\nmerge_days(o,{'a':2})\nassert o=={'b':1}"),
    ("p", "javascript", "short(n): turn a number into short text: 1530 -> '1.5K', 2400000 -> '2.4M', 7100000000 -> '7.1B', 1.2e12 -> '1.2T', 950 -> '950', -1530 -> '-1.5K'; anything that is not a finite number -> '–'.",
     "function short(n){if(typeof n!=='number'||!isFinite(n))return '–';const s=n<0?'-':'',a=Math.abs(n);for(const [v,u] of [[1e12,'T'],[1e9,'B'],[1e6,'M'],[1e3,'K']])if(a>=v)return s+(a/v).toFixed(1)+u;return s+a}",
     "const A=require('assert');A.equal(short(1530),'1.5K');A.equal(short(2400000),'2.4M');A.equal(short(7.1e9),'7.1B');A.equal(short(1.2e12),'1.2T');A.equal(short(950),'950');A.equal(short(-1530),'-1.5K');A.equal(short(null),'–');A.equal(short(NaN),'–')"),
    ("p", "javascript", "esc(s): make text safe inside HTML by replacing & < > \" with their entities; null and undefined give an empty text; numbers are turned into text.",
     "function esc(s){return String(s==null?'':s).replace(/[&<>\"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','\"':'&quot;'}[c]))}",
     "const A=require('assert');A.equal(esc('<b>\"a\" & b</b>'),'&lt;b&gt;&quot;a&quot; &amp; b&lt;/b&gt;');A.equal(esc(null),'');A.equal(esc(undefined),'');A.equal(esc(5),'5')"),
    ("p", "python", "streak(closes): return how many days in a row the last closes rose (positive) or fell (negative): [1,2,3] -> 2, [5,4,3,2] -> -3, [1,2,2] -> 0, fewer than two values -> 0.",
     "def streak(closes):\n    n = 0\n    for a, b in zip(closes[-2::-1], closes[:0:-1]):\n        s = (b > a) - (b < a)\n        if s == 0 or (n and (n > 0) != (s > 0)):\n            break\n        n += s\n    return n",
     "assert streak([1,2,3])==2\nassert streak([5,4,3,2])==-3\nassert streak([1,2,2])==0\nassert streak([3,1,2])==1\nassert streak([7])==0\nassert streak([])==0"),
    ("p", "python", "retry(fn, tries, sleep): call fn() until it returns without an exception, at most `tries` times, calling sleep(2 ** k) after the k-th failure (k from 0) but not after the last one; when every try fails raise the last exception.",
     "def retry(fn, tries, sleep):\n    for k in range(tries):\n        try:\n            return fn()\n        except Exception:\n            if k == tries - 1:\n                raise\n            sleep(2 ** k)",
     "L=[];c=[0]\ndef f():\n    c[0]+=1\n    if c[0]<3: raise ValueError('x%d'%c[0])\n    return 'ok'\nassert retry(f,5,L.append)=='ok' and L==[1,2]\nL.clear();c[0]=-9\ntry:\n    retry(f,2,L.append); assert False,'should raise'\nexcept ValueError as e: assert str(e)=='x-7'\nassert L==[1]"),
    ("t", "python", "stale(docs, now, hours): docs is a dict name -> last update as a unix time in seconds or None. Return the names, sorted, that are older than `hours` hours or have no time.",
     "def stale(docs, now, hours):\n    return sorted(k for k, v in docs.items() if v is None or now - v > hours * 3600)",
     "assert stale({'b':0,'a':None,'c':7200},7300,2)==['a','b']\nassert stale({'x':100},7300,2)==[]\nassert stale({},1,1)==[]"),
    ("t", "javascript", "spark(values, w, h): return the `d` text of an SVG path through all values: x spread evenly from 0 to w, y from h (lowest) to 0 (highest), both rounded to one decimal without a trailing .0, as 'M0 10L5 0L10 5'. When all values are equal y is h/2.",
     "function spark(v,w,h){const lo=Math.min(...v),hi=Math.max(...v),r=x=>+x.toFixed(1);return 'M'+v.map((a,i)=>r(v.length>1?w*i/(v.length-1):0)+' '+r(hi===lo?h/2:h-(a-lo)/(hi-lo)*h)).join('L')}",
     "const A=require('assert');A.equal(spark([1,3,2],10,10),'M0 10L5 0L10 5');A.equal(spark([4,4],8,6),'M0 3L8 3');A.equal(spark([0,1,2,3],10,9),'M0 9L3.3 6L6.7 3L10 0')"),
    ("t", "python", "groups(rows, key): rows is a list of dicts. Return a list of (value, count) for the values of `key`, rows without the key counted under 'unknown', most frequent first and then by name.",
     "def groups(rows, key):\n    c = {}\n    for r in rows:\n        v = r.get(key, 'unknown')\n        c[v] = c.get(v, 0) + 1\n    return sorted(c.items(), key=lambda x: (-x[1], x[0]))",
     "assert groups([{'s':'b'},{'s':'a'},{'s':'b'},{},{'s':'a'}],'s')==[('a',2),('b',2),('unknown',1)]\nassert groups([],'s')==[]"),
    ("x", "python", "max_drawdown(closes): return the worst fall from an earlier high as a percent rounded to 1 decimal, 0.0 or negative: [100,120,90,130] -> -25.0. None values are skipped. Fewer than two known values -> 0.0.",
     "def max_drawdown(closes):\n    hi, w = None, 0.0\n    for c in closes:\n        if c is None:\n            continue\n        hi = c if hi is None else max(hi, c)\n        w = min(w, c / hi - 1)\n    return round(w * 100, 1) + 0.0",
     "assert max_drawdown([100,120,90,130])==-25.0\nassert max_drawdown([1,2,3])==0.0\nassert max_drawdown([100,None,50])==-50.0\nassert max_drawdown([])==0.0\nassert max_drawdown([200,100,300,140])==-53.3"),
    ("x", "python", "golden_cross(closes, fast, slow): return the positions at which the simple moving average over `fast` closes goes from below or equal to above the one over `slow` closes; both averages must exist at the position and at the one before.",
     "def golden_cross(closes, fast, slow):\n    def m(i, n):\n        return sum(closes[i-n+1:i+1]) / n\n    return [i for i in range(slow, len(closes)) if m(i-1, fast) <= m(i-1, slow) and m(i, fast) > m(i, slow)]",
     "assert golden_cross([5,4,3,2,3,5,7],2,4)==[5]\nassert golden_cross([1,2,3,4,5],2,3)==[]\nassert golden_cross([3,3,3,3,4],1,2)==[4]"),
    ("x", "python", "split_adjust(bars, splits): bars is a list of (date, close), splits a list of (date, ratio) meaning ratio new shares for one old from that date on. Return the bars with every close before a split's date divided by its ratio, for all splits, rounded to 4 decimals, in the same order.",
     "def split_adjust(bars, splits):\n    out = []\n    for d, c in bars:\n        for s, r in splits:\n            if d < s:\n                c = c / r\n        out.append((d, round(c, 4)))\n    return out",
     "assert split_adjust([('2026-01-01',100),('2026-01-05',50),('2026-02-01',10)],[('2026-01-05',2),('2026-02-01',5)])==[('2026-01-01',10.0),('2026-01-05',10.0),('2026-02-01',10)]\nassert split_adjust([('2026-01-01',7)],[])==[('2026-01-01',7)]"),
    ("x", "python", "batches(calls_per_minute, times): times is a sorted list of seconds at which calls are wanted. Return the times at which each call may start when no window of 60 seconds may hold more than calls_per_minute starts (a start exactly 60 seconds after another is outside its window); a call never starts before it is wanted and the order stays.",
     "def batches(calls_per_minute, times):\n    out = []\n    for t in times:\n        if len(out) >= calls_per_minute:\n            t = max(t, out[-calls_per_minute] + 60)\n        if out:\n            t = max(t, out[-1])\n        out.append(t)\n    return out",
     "assert batches(2,[0,1,2,3])==[0,1,60,61]\nassert batches(1,[0,100,110])==[0,100,160]\nassert batches(5,[1,2])==[1,2]"),
    ("x", "python", "percentile_rank(history, value): return the percent (0 to 100, rounded to 0 decimals, as an int) of history values that are lower than value plus half of those equal to it; None values in history don't count; an empty history gives None.",
     "def percentile_rank(history, value):\n    h = [x for x in history if x is not None]\n    if not h:\n        return None\n    return int(round(100 * (sum(x < value for x in h) + sum(x == value for x in h) / 2) / len(h)))",
     "assert percentile_rank([1,2,3,4],3)==62\nassert percentile_rank([1,None,3],9)==100\nassert percentile_rank([],1) is None\nassert percentile_rank([None],1) is None\nassert percentile_rank([5,5],5)==50"),
    ("x", "python", "compact(doc): doc is made of dicts, lists, numbers, texts and None. Return a copy where floats are rounded to 4 decimals, NaN and infinite floats become None, and dict keys whose value is None (also after this) are left out; None inside lists stays.",
     "def compact(doc):\n    import math\n    if isinstance(doc, float):\n        return round(doc, 4) if math.isfinite(doc) else None\n    if isinstance(doc, dict):\n        d = {k: compact(v) for k, v in doc.items()}\n        return {k: v for k, v in d.items() if v is not None}\n    if isinstance(doc, list):\n        return [compact(v) for v in doc]\n    return doc",
     "assert compact({'a':1.23456,'b':None,'c':float('nan'),'d':[None,float('inf'),{'e':None,'f':2}],'g':True})=={'a':1.2346,'d':[None,None,{'f':2}],'g':True}\nassert compact([])==[]"),
    ("x", "python", "next_session(day, holidays): day is 'YYYY-MM-DD', holidays a set of such texts. Return the next day after it that is no Saturday, Sunday or holiday, as text.",
     "def next_session(day, holidays):\n    from datetime import date, timedelta\n    d = date.fromisoformat(day)\n    while True:\n        d += timedelta(days=1)\n        if d.weekday() < 5 and d.isoformat() not in holidays:\n            return d.isoformat()",
     "assert next_session('2026-12-24',{'2026-12-25'})=='2026-12-28'\nassert next_session('2026-12-28',set())=='2026-12-29'\nassert next_session('2026-12-31',{'2027-01-01'})=='2027-01-04'"),
    ("x", "javascript", "ago(then, now): both are milliseconds. Return 'just now' under a minute, then '5 min ago', '1 hour ago', '3 hours ago', '1 day ago', '6 days ago' with whole units rounded down.",
     "function ago(then,now){const m=Math.floor((now-then)/6e4);if(m<1)return 'just now';if(m<60)return m+' min ago';const h=Math.floor(m/60);if(h<24)return h+(h===1?' hour ago':' hours ago');const d=Math.floor(h/24);return d+(d===1?' day ago':' days ago')}",
     "const A=require('assert');A.equal(ago(0,59000),'just now');A.equal(ago(0,5*6e4+9),'5 min ago');A.equal(ago(0,36e5),'1 hour ago');A.equal(ago(0,3.9*36e5),'3 hours ago');A.equal(ago(0,30*36e5),'1 day ago');A.equal(ago(0,6*864e5),'6 days ago')"),
    ("x", "javascript", "ticks(lo, hi, most): return round axis values between lo and hi, both included when round: the step is the smallest of 1, 2 or 5 times a power of ten that gives at most `most` values; as numbers without rounding noise.",
     "function ticks(lo,hi,most){for(let p=-6;p<13;p++)for(const m of [1,2,5]){const s=m*Math.pow(10,p),a=Math.ceil(lo/s-1e-9),b=Math.floor(hi/s+1e-9);if(b-a+1<=most){const o=[];for(let i=a;i<=b;i++)o.push(+(i*s).toFixed(8));return o}}return []}",
     "const A=require('assert');A.deepEqual(ticks(0,10,6),[0,2,4,6,8,10]);A.deepEqual(ticks(0,1,6),[0,.2,.4,.6,.8,1]);A.deepEqual(ticks(13,47,5),[20,30,40]);A.deepEqual(ticks(-5,5,3),[-5,0,5])"),
    ("x", "javascript", "async getJson(url, fetcher, tries): call await fetcher(url); when the answer has ok true return await answer.json(); when status is 429 or 500 and above try again, at most `tries` calls in all; any other status, or running out of tries, returns null; an exception from fetcher counts like a 500.",
     "async function getJson(url,fetcher,tries){for(let i=0;i<tries;i++){let r;try{r=await fetcher(url)}catch(e){continue}if(r.ok)return await r.json();if(r.status!==429&&r.status<500)return null}return null}",
     "const A=require('assert');(async()=>{let n=0;const f=a=>async()=>{const x=a[Math.min(n++,a.length-1)];if(x==='boom')throw new Error('x');return x===200?{ok:true,status:200,json:async()=>({v:1})}:{ok:false,status:x}};A.deepEqual(await getJson('u',f([429,'boom',200]),3),{v:1});A.equal(n,3);n=0;A.equal(await getJson('u',f([404,200]),3),null);A.equal(n,1);n=0;A.equal(await getJson('u',f([500]),2),null);A.equal(n,2)})().catch(e=>{console.error(e.message);process.exit(1)})"),
    ("x", "python", "handler(event, store): a small web address handler. event is a dict with 'method' and 'path'. GET /items gives 200 and the sorted keys of the dict store; GET /items/<key> gives 200 and the value, or 404 and {'error': 'not found'}; any other method gives 405 and {'error': 'read only'}; any other path 404 and {'error': 'not found'}. Return {'statusCode': number, 'body': JSON text}.",
     "def handler(event, store):\n    import json\n    def r(c, b):\n        return {'statusCode': c, 'body': json.dumps(b)}\n    if event['method'] != 'GET':\n        return r(405, {'error': 'read only'})\n    p = event['path'].strip('/').split('/')\n    if p == ['items']:\n        return r(200, sorted(store))\n    if len(p) == 2 and p[0] == 'items' and p[1] in store:\n        return r(200, store[p[1]])\n    return r(404, {'error': 'not found'})",
     "import json\ns={'b':2,'a':{'x':1}}\nh=lambda m,p:(lambda r:(r['statusCode'],json.loads(r['body'])))(handler({'method':m,'path':p},s))\nassert h('GET','/items')==(200,['a','b'])\nassert h('GET','/items/a')==(200,{'x':1})\nassert h('GET','/items/z')==(404,{'error':'not found'})\nassert h('POST','/items')==(405,{'error':'read only'})\nassert h('GET','/')==(404,{'error':'not found'})"),
    ("x", "python", "dedupe_alerts(alerts, quiet): alerts is a list of (time in seconds, name) sorted by time. Return those that are sent when an alert with the same name is held back if one of that name was SENT less than `quiet` seconds before.",
     "def dedupe_alerts(alerts, quiet):\n    last, out = {}, []\n    for t, n in alerts:\n        if n not in last or t - last[n] >= quiet:\n            out.append((t, n))\n            last[n] = t\n    return out",
     "assert dedupe_alerts([(0,'a'),(5,'a'),(6,'b'),(9,'a'),(10,'a')],10)==[(0,'a'),(6,'b'),(10,'a')]\nassert dedupe_alerts([],5)==[]\nassert dedupe_alerts([(0,'a'),(8,'a'),(12,'a'),(16,'a')],10)==[(0,'a'),(12,'a')]"),
]


def jh_tasks(rows=None, ids=None):
    for i, (s, lang, ask, right, test) in enumerate(rows or JH):
        name = ask.split("(")[0].replace("async ", "")
        yield {"id": ids[i] if ids else "own/justhodl/%d" % i, "kind": "justhodl", "lang": lang, "shelf": S[s], "entry": name, "stub": "", "test": test, "words": lang + ": " + ask,
               "ask": "Write this %s function.\n\n%s\n\nGive the whole function in one code block, without examples." % ("Python" if lang == "python" else "JavaScript", ask), "right": "```%s\n%s\n```" % (lang, right)}


def tasks():
    for g in (sql_tasks, data_tasks, web_tasks, shell_tasks, jh_tasks):
        yield from g()
