"""ns_taiwan - English names for the tables Taiwan's central bank and statistics office serve in Chinese.
A table is {column name: English}; a column that is not named here is not kept."""
YOY = "change on a year earlier"
M, B, P = "NT dollars, millions", "NT dollars, 100 millions", "Percent"

# file: (category, unit, {first head: English}, {second head: (English, unit)}, keep the year change columns)
CBC = {
    "EF01M01": ("money", B, {"準備貨幣": "Reserve money", "通貨淨額": "Currency in circulation", "貨幣總計數-M1A": "Money supply M1A", "貨幣總計數-M1B": "Money supply M1B", "貨幣總計數-M2": "Money supply M2"}, {"日平均": "daily average", "期底": "end of month"}, True),
    "EF10M01": ("money", M, {"通貨淨額-日平均": "Currency in circulation, seasonally adjusted", "準備貨幣-日平均": "Reserve money, seasonally adjusted", "貨幣總計數-M1A-日平均": "Money supply M1A, seasonally adjusted", "貨幣總計數-M1B-日平均": "Money supply M1B, seasonally adjusted",
                             "貨幣總計數-M2-日平均": "Money supply M2, seasonally adjusted", "主要金融機構存款-日平均": "Deposits at major financial institutions, seasonally adjusted", "主要金融機構放款與投資-日平均": "Loans and investments of major financial institutions, seasonally adjusted"}, {}, False),
    "EF12M01": ("money", M, {"其他貨幣機構準備金-計": "Bank reserves, end of month", "全體貨幣機構以外各部門持有通貨-計": "Currency held outside banks, end of month", "準備貨幣": "Reserve money, end of month"}, {}, False),
    "EF03M01": ("money", B, {"貨幣機構存款-合計": "Deposits, total", "貨幣機構存款-企業及個人存款-活期性存款": "Demand deposits of companies and persons", "貨幣機構存款-企業及個人存款-定期及定期儲蓄存款": "Time deposits of companies and persons",
                             "貨幣機構存款-企業及個人存款-外匯存款": "Foreign currency deposits of companies and persons", "貨幣機構存款-郵政儲金": "Postal savings", "貨幣機構存款-政府存款": "Government deposits"}, {}, False),
    "EFA4M01": ("credit", B, {"貨幣機構放款與投資(性質別)-合計": "Bank loans and investments, total", "貨幣機構放款與投資(性質別)-放款": "Bank loans", "貨幣機構放款與投資(性質別)-對非金融機構證券投資": "Bank holdings of securities",
                              "主要金融機構放款與投資對象別-對政府債權": "Bank credit to the government", "主要金融機構放款與投資對象別-對公營事業債權": "Bank credit to state companies", "主要金融機構放款與投資對象別-對民間部門債權": "Bank credit to the private sector"}, {}, True),
    "EF99M01": ("credit", M, {"消費者貸款-小計": "Consumer loans, total", "消費者貸款-購置住宅貸款": "House purchase loans", "消費者貸款-房屋修繕貸款": "House repair loans", "消費者貸款-汽車貸款": "Car loans", "消費者貸款-其他個人消費性貸款": "Other consumer loans", "消費者貸款-信用卡循環信用餘額": "Credit card revolving balances", "建築貸款": "Construction loans"}, {}, True),
    "EF23M01": ("money", M, {"資產合計=負債權益合計": "Central bank balance sheet, total assets", "國外資產": "Central bank foreign assets", "對金融機構債權-計": "Central bank claims on financial institutions"}, {}, False),
    "EF25M01": ("money", M, {"通貨發行額": "Banknotes and coins issued", "政府存款-計": "Government deposits at the central bank", "金融機構存款-準備性存款": "Bank reserves at the central bank", "央行發行單券-定期存單": "Central bank certificates of deposit"}, {}, False),
    "EF07M01": ("reserves", None, {"外匯存底(百萬美元)": ("Foreign exchange reserves", "US dollars, millions"), "消費者物價指數年增率": ("Consumer prices, " + YOY, P, "prices"), "退票張數比率": ("Bounced cheques, share of all", P, "credit")}, {}, False),
    "EG27M01": ("business", M, {"上市股票-公司家數": ("Listed companies", "Number"), "上市股票-總市值": "Stock market value", "上市股票-總成交值": "Stock turnover in the month", "上市股票-日平均成交值": "Stock turnover, daily average", "加權平均股價指數": ("Stock price index (TAIEX), monthly average", "Index, 1966 = 100")}, {}, False),
    "EG2AM01": ("rates", P, {"重貼現率": "Central bank discount rate", "擔保放款融通利率": "Central bank rate on secured loans", "短期融通": "Central bank rate on unsecured loans"}, {}, False),
    "EG2BM01": ("rates", P, {"一個月期存款牌告利率": "One month deposit rate, five largest banks", "一年期存款牌告利率": "One year deposit rate, five largest banks", "基準放款利率": "Base lending rate, five largest banks"}, {}, False),
    "EG37M01": ("rates", P, {"隔夜-加權平均": "Interbank overnight rate, average", "隔夜-最高": "Interbank overnight rate, highest", "隔夜-最低": "Interbank overnight rate, lowest", "1週-加權平均": "Interbank one week rate, average", "2週-加權平均": "Interbank two week rate, average"}, {}, False),
    "EG41M01": ("rates", P, {"商業本票-初級市場-1-30天": "Commercial paper rate, 1 to 30 days, primary market", "商業本票-初級市場-31-90天": "Commercial paper rate, 31 to 90 days, primary market", "商業本票-初級市場-91-180天": "Commercial paper rate, 91 to 180 days, primary market",
                             "商業本票-次級市場-1-30天": "Commercial paper rate, 1 to 30 days, secondary market", "商業本票-次級市場-31-90天": "Commercial paper rate, 31 to 90 days, secondary market", "可轉讓定期存單-次級市場-1-90天": "Certificates of deposit, 1 to 90 days, secondary market",
                             "國庫券-初級市場-1-91天": "Treasury bill rate, up to 91 days, primary market", "國庫券-初級市場-92-182天": "Treasury bill rate, 92 to 182 days, primary market", "國庫券-初級市場-183-364天": "Treasury bill rate, 183 to 364 days, primary market", "公債附條件交易利率-次級市場-1-30天": "Government bond repo rate, 1 to 30 days"}, {}, False),
    "EG43M01": ("rates", P, {"政府公債-3年期": "Government bond issue yield, 3 years", "政府公債-5年期": "Government bond issue yield, 5 years", "政府公債-7年期": "Government bond issue yield, 7 years", "政府公債-10年期": "Government bond issue yield, 10 years",
                             "公司債-5年期": "Corporate bond issue yield, 5 years", "十年期政府公債次級市場利率": "10 year government bond yield, secondary market"}, {}, False),
    "EG46M01": ("trade", "US dollars, millions", {"出口外匯收入金額-合計": "Foreign exchange receipts for exports", "進口外匯支出金額-合計": "Foreign exchange payments for imports"}, {}, False),
    "BP01M01": ("fx", "NT dollars", {"新台幣NTD/USD": "New Taiwan dollars per US dollar"}, {}, False),
    "EG21M01": ("credit", M, {"合計": "Money market instruments, all", "國庫券": "Treasury bills", "商業本票": "Commercial paper"}, {"發行類": "issued", "餘額": "outstanding"}, False),
    "EGA4M01": ("gov", M, {"合計": "Government bonds, all", "中央政府發行": "Central government bonds"}, {"發行額": "issued", "償還額": "repaid", "餘額": "outstanding"}, False),
    "EG02M01": ("retail", M, {"信用卡-簽帳金額-合計": "Credit card spending, total", "信用卡-簽帳金額-國內": "Credit card spending at home", "信用卡-簽帳金額-國外": "Credit card spending abroad", "信用卡-循環信用餘額": "Credit card revolving credit"}, {}, False),
}
SIDES = {"淨額": "balance", "收入": "receipts", "支出": "payments"}
BOP = {"經常帳": "Current account", "商品": "Goods", "服務": "Services", "服務-旅行": "Travel services", "服務-運輸": "Transport services", "初次所得": "Primary income", "二次所得": "Secondary income"}
PLAIN = {"原始值": "", "金額": "", "期底餘額": ""}

# Statistics office tables: code -> (category, name, {column number: (English, unit)})
DGBAS = {
    "A030101015": ("prices", {"1": ("Consumer price index, all items", "Index"), "2": ("Consumer price index, food", "Index"), "6": ("Consumer price index, meat", "Index"), "3": ("Consumer price index, cereals", "Index"), "11": ("Consumer price index, fish and seafood", "Index")}),
    "A030102015": ("prices", {"2": ("Consumer price index, goods", "Index"), "3": ("Consumer price index, goods without food", "Index"), "4": ("Consumer price index, core goods", "Index"), "5": ("Consumer price index, fruit, vegetables and energy", "Index"),
                              "6": ("Consumer price index, non-durable goods", "Index"), "8": ("Consumer price index, semi-durable goods", "Index"), "9": ("Consumer price index, durable goods", "Index"), "10": ("Consumer price index, services", "Index"),
                              "11": ("Consumer price index, services without food", "Index"), "12": ("Consumer price index, meals away from home", "Index")}),
    "A030301015": ("prices", {"1": ("Import price index, all items, US dollar basis", "Index")}),
    "A030302015": ("prices", {"1": ("Import price index, all items, second basis", "Index")}),
    "A030401015": ("prices", {"1": ("Export price index, all items, US dollar basis", "Index")}),
    "A030402015": ("prices", {"1": ("Export price index, all items, second basis", "Index")}),
    "A050104010": ("industry", {"1": ("Industrial production index, all industry", "Index"), "4": ("Industrial production index, manufacturing", "Index")}),
    "A030501015": ("housing", {"1": ("Construction cost index, all", "Index"), "2": ("Construction cost index, materials", "Index"), "3": ("Construction cost index, cement products", "Index"), "6": ("Construction cost index, metal products", "Index")}),
    "A040107010": ("jobs", {"3": ("Labour force", "Thousand persons"), "4": ("Employed persons", "Thousand persons"), "5": ("Unemployed persons", "Thousand persons"), "8": ("Labour force participation rate", P), "12": ("Unemployment rate", P)}),
}
