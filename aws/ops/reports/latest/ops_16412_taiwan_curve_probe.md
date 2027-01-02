- `03:19:42` swagger: 200, 476923 bytes
- `03:19:42` info: {"description": "本平臺提供櫃檯買賣市場資料服務API，包含上櫃、興櫃、創櫃及債券等發行及交易資訊，歡迎各位介接使用。<br><br>[使用條款](https://www.tpex.org.tw/web/inc/gtsm_disclaimer.php?l=zh-tw)<br>[聯絡窗口](mailTo:apiteam@swagger.io)", "version": "1.0.0", "title": "證券櫃檯買賣中心 OpenAPI"}
**Status:** success  
**Duration:** 221.6s  
**Finished:** 2026-12-28T03:23:22+00:00  

## Log
- `03:19:42` /tpex_mainboard_peratio_analysis ['上櫃'] 上櫃股票個股本益比、殖利率、股價淨值比 params=[]
- `03:19:42` /tphd_constituents ['指數系列'] 櫃買「高殖利率指數」當日成分股 params=[]
- `03:19:42` /tphd_change ['指數系列'] 櫃買「高殖利率指數」當日收盤指數 params=[]
- `03:19:42` /tpex_dpsp_monthly_CBmcs007 ['債券'] 可轉債資產交換ASO及ASW銀行承作餘額 params=[]
- `03:19:42` /tpex_international_bond_quotes ['債券'] 國際債券當日盤中報價行情表(含寶島債) params=[]
- `03:19:42` /tpex_international_bond_trade ['債券'] 國際債券當日盤中成交行情表(含寶島債) params=[]
- `03:19:42` /tpex_international_bond_issue_investor ['債券'] 國際債券(一般投資人) params=[]
- `03:19:42` /tpex_international_bond_issue_org ['債券'] 國際債券(僅售予專業投資人者) params=[]
- `03:19:42` /BDdos216UTF ['債券'] 美元固定利率不可贖回國際債券理論價格 params=[]
- `03:19:42` /BDdos215UTF ['債券'] 美元附息固定利率可贖回國際債券理論價格 params=[]
- `03:19:42` /BDdos209UTF ['債券'] 美元零息可贖回國際債券理論價格 params=[]
- `03:19:42` /bond_cb_daily ['債券'] 轉(交)換公司債買賣斷券商買賣日報表 params=[]
- `03:19:42` /mopsfin_t187ap07_O_basi ['財務報表'] 上櫃公司資產負債表(金融業) params=[]
- `03:19:42` /mopsfin_t187ap07_O_bd ['財務報表'] 上櫃公司資產負債表(證券期貨業) params=[]
- `03:19:42` /mopsfin_t187ap07_O_ci ['財務報表'] 上櫃公司資產負債表(一般業) params=[]
- `03:19:42` /mopsfin_t187ap07_O_fh ['財務報表'] 上櫃公司資產負債表(金控業) params=[]
- `03:19:42` /mopsfin_t187ap07_O_ins ['財務報表'] 上櫃公司資產負債表(保險業) params=[]
- `03:19:42` /mopsfin_t187ap07_O_mim ['財務報表'] 上櫃公司資產負債表(異業) params=[]
- `03:19:42` /mopsfin_t187ap07_U_bd ['財務報表'] 興櫃公司資產負債表-證券期貨業 params=[]
- `03:19:42` /mopsfin_t187ap07_U_ci ['財務報表'] 興櫃公司資產負債表-一般業 params=[]
- `03:19:42` /mopsfin_t187ap07_U_fh ['財務報表'] 興櫃公司資產負債表-金控業 params=[]
- `03:19:42` /mopsfin_t187ap07_U_ins ['財務報表'] 興櫃公司資產負債表-保險業 params=[]
- `03:19:42` /mopsfin_t187ap07_U_mim ['財務報表'] 興櫃公司資產負債表-異業 params=[]
- `03:19:42` /mopsfin_t187ap07_U_basi ['財務報表'] 興櫃公司資產負債表-金融業 params=[]
- `03:19:42` /bond_ISSBD1_data ['債券'] 公債發行資料下載 params=[]
- `03:19:42` /bond_ISSBD2_data ['債券'] 外國金融債發行資料下載 params=[]
- `03:19:42` /bond_ISSBD3_data ['債券'] 金融債發行資料下載 params=[]
- `03:19:42` /bond_ISSBD4_data ['債券'] 普通債發行資料下載 params=[]
- `03:19:42` /bond_ISSBD5_data ['債券'] 轉(交)換債發行資料下載 params=[]
- `03:19:42` /bond_ISSBD6_data ['債券'] 海外轉換債發行資料下載 params=[]
- `03:19:42` /bond_ISSBD7_data ['債券'] 附認股權公司債發行資料下載 params=[]
- `03:19:42` /bond_ISSBD8_data ['債券'] 海外附認股權公司債發行資料下載 params=[]
- `03:19:42` /bond_ISSBD9_data ['債券'] 海外普通債發行資料下載 params=[]
- `03:19:42` /bond_ISSBD10_data ['債券'] 國際債券(寶島債券)-本國發行人及第一、二上市(櫃)公司之外國發行人發行資料下載 params=[]
- `03:19:42` /bond_ISSBD11_data ['債券'] 國際債券(寶島債券)-外國發行人(在我國未公開發行股權商品者)發行資料下載 params=[]
- `03:19:42` /tphd_index ['指數系列'] 高殖利率指數歷史收盤指數 params=[]
- `03:19:45` /tpex_mainboard_peratio_analysis -> 200 rows=899 first=[{"Date": "1151224", "SecuritiesCompanyCode": "1240", "CompanyName": "茂生農經", "PriceEarningRatio": "11.33", "DividendPerShare": "0.50000000", "YieldRatio": "0.96", "PriceBookRatio": "1.60"}, {"Date": "1151224", "SecuritiesCompanyCode": "1259", "CompanyName": "安心", "PriceEarningRatio": "18.24", "DividendPerShare": "1.20000000", "YieldRatio": "1.60", "PriceBookRatio": "0.87"}]
- `03:19:48` /tphd_constituents -> 200 rows=60 first=[{"Date": "1151224", "SecuritiesCompanyCode": "3078", "CompanyName": "僑威"}, {"Date": "1151224", "SecuritiesCompanyCode": "3088", "CompanyName": "艾訊"}]
- `03:19:50` /tphd_change -> 200 rows=2 first=[{"Date": "1151224", "Name": "櫃買公司治理指數", "Index": "292.54", "Change": "-0.46"}, {"Date": "1151224", "Name": "櫃買公司治理報酬指數", "Index": "447.55", "Change": "-0.46"}]
- `03:19:52` /tpex_dpsp_monthly_CBmcs007 -> 200 rows=16 first=[{"Date": "1151201", "FinancialInstitutionsCode": "102T", "FinancialInstitutionsName": "合作金庫證券公司", "ASWFixedIncomeOutstanding": "93000", "ASOOptionOutstanding": "0", "TotalOutstanding": "93000"}, {"Date": "1151201", "FinancialInstitutionsCode": "218T", "FinancialInstitutionsName": "亞東證券公司", "ASWFixedIncomeOutstanding": "146750", "ASOOptionOutstanding": "0", "TotalOutstanding": "146750"}]
- `03:19:54` /tpex_international_bond_quotes -> 200 rows=18 first=[{"Date": "20261224", "Time": "163004", "BondCode": "F00922", "BondName": "P21BNP2", "BidYieldPrice": "099.5000", "AskYieldPrice": "099.8000"}, {"Date": "20261224", "Time": "163004", "BondCode": "F00923", "BondName": "P21BNP3", "BidYieldPrice": "099.5000", "AskYieldPrice": "099.8000"}]
- `03:19:56` /tpex_international_bond_trade -> 200 rows=1 first=[{"Date": "20261224", "Time": "163003", "BondCode": "", "BondName": "", "LastField": "", "Change": "", "Highest": "", "Lowest": "", "Volume": "", "LastClose": ""}]
- `03:19:58` /tpex_international_bond_issue_investor -> 200 rows=7 first=[{"Date": "20261227", "BondCode": "F02273", "ShortName": "22SG8", "Issuer": "Societe Generale", "IssuingDate": "20220920", "MaturityDate": "20270920", "Tenor": "5", "CurrencyDenomination": "AUD", "AmountOfIssuance": "4000000", "Coupon": "5.000", "IRR": "0", "EarlyRedemption": "Not Applicable", "NonCallPeriodYearxCallFrequencyYear": "Not Applicable", "SecuritiesUnderwriterOrFinancialConsultingCompany": "E.SUN BankSinoPac Securities", "LiquidityProvider": "SinoPac Securities", "ISIN": "XS2347721396", "BondDatabase": "https://mopsov.twse.com.tw/mops/web/t113sb02?encodeURIComponent=1&firstin=true&id=&colorchg=&TYPEK=all&step=11&co_id=E0010&MONYR_REG=202209&BOND_ID=F02273&KIND=A"}, {"Date": "2026
- `03:20:02` /tpex_international_bond_issue_org -> 200 rows=928 first=[{"Date": "20261227", "BondCode": "F16902", "ShortName": "P21PMH1", "Issuer": "Phu My Hung Development Corporation", "IssuingDate": "20211229", "MaturityDate": "20261229", "Tenor": "5", "CurrencyDenomination": "USD", "AmountOfIssuance": "150000000", "Coupon": "2.000", "IRR": "0", "EarlyRedemption": "Not Applicable", "NonCallPeriodYearxCallFrequencyYear": "Not Applicable", "SecuritiesUnderwriterOrFinancialConsultingCompany": "Cathay United BankChinatrust BankCooperative BankMega BankTaipei Fubon Bank", "LiquidityProvider": "Taipei Fubon Bank", "ISIN": "TW000F169024", "BondDatabase": "https://mopsov.twse.com.tw/mops/web/t113sb02?encodeURIComponent=1&firstin=true&id=&colorchg=&TYPEK=all&step=11
- `03:20:03` /BDdos216UTF -> 200 rows=22 first=[{"資料日期": "20261224", "債券代碼": "F00226", "債券簡稱": "P22CABEI1", "發行人": "Central American Bank for Economic Integration", "發行日": "20221129", "到期日": "20321129", "信用評等": "AA+", "利率": "5.229", "理論價格含息": "103.701818", "應計利息": ".358151", "除息價格": "103.343667"}, {"資料日期": "20261224", "債券代碼": "F07502", "債券簡稱": "P16ISBI1", "發行人": "Intesa Sanpaolo Bank Ireland p.l.c", "發行日": "20160115", "到期日": "20280115", "信用評等": "BBB+", "利率": "4.25", "理論價格含息": "101.631776", "應計利息": "1.877083", "除息價格": "99.754693"}]
- `03:20:07` /BDdos215UTF -> 200 rows=135 first=[{"資料日期": "20261224", "債券代碼": "F00811", "債券簡稱": "P21DB6", "發行人": "Deutsche Bank Aktiengesellschaft", "發行日": "20211007", "到期日": "20361007", "信用評等": "A", "利率": "2.53", "贖回期間結構": "3.000 x 1.000", "公平價格含隱含息": "80.374154", "隱含應計利息": ".575315", "扣除隱含息價格": "79.798839"}, {"資料日期": "20261224", "債券代碼": "F00817", "債券簡稱": "P22DB5", "發行人": "Deutsche Bank Aktiengesellschaft", "發行日": "20220310", "到期日": "20290310", "信用評等": "A", "利率": "2.97", "贖回期間結構": "1.000 x 1.000", "公平價格含隱含息": "99.222369", "隱含應計利息": "2.392274", "扣除隱含息價格": "96.830095"}]
- `03:20:10` /BDdos209UTF -> 200 rows=277 first=[{"資料日期": "20261224", "債券代碼": "F00807", "債券簡稱": "P21DB2", "發行人": "Deutsche Bank Aktiengesellschaft", "發行日": "20210226", "到期日": "20510226", "信用評等": "A", "隱含利率%": "3.475", "贖回期間結構": "5.00 x 1.00", "理論價格": "66.738355", "隱含應計利息": "22.027473", "扣除隱含息價格": "44.710881"}, {"資料日期": "20261224", "債券代碼": "F00814", "債券簡稱": "P22DB2", "發行人": "Deutsche Bank Aktiengesellschaft", "發行日": "20220127", "到期日": "20370127", "信用評等": "A", "隱含利率%": "3.05", "贖回期間結構": "1.00 x 1.00", "理論價格": "93.411165", "隱含應計利息": "15.889453", "扣除隱含息價格": "77.521712"}]
- `03:20:12` /bond_cb_daily -> 200 rows=1 first=[{"Date": "20261227", "FinancialInstitutionsCode": null, "FinancialInstitutionsName": null, "ParValueOfPurchase": null, "AmountOfPurchase": null, "ParValueOfSell": null, "AmountOfSell": null}]
- `03:20:14` /mopsfin_t187ap07_O_basi -> 200 rows=1 first=[{"出表日期": "1151227", "年度": "", "季別": "", "公司代號": "", "公司名稱": "", "現金及約當現金": "", "存放央行及拆借銀行同業": "", "透過損益按公允價值衡量之金融資產": "", "透過其他綜合損益按公允價值衡量之金融資產": "", "按攤銷後成本衡量之債務工具投資": "", "避險之衍生金融資產淨額": "", "附賣回票券及債券投資淨額": "", "應收款項－淨額": "", "當期所得稅資產": "", "待出售資產－淨額": "", "待分配予業主之資產－淨額": "", "貼現及放款－淨額": "", "採用權益法之投資－淨額": "", "受限制資產－淨額": "", "其他金融資產－淨額": "", "保險合約資產": "", "再保險合約資產": "", "不動產及設備－淨額": "", "使用權資產－淨額": "", "投資性不動產投資－淨額": "", "無形資產－淨額": "", "遞延所得稅資產": "", "其他資產－淨額": "", "資產總額": "", "央行及銀行同業存款": "", "央行及同業融資": "", "透過損益按公允價值衡量之金融負債": "", "避險之衍生金融負債－淨額": "", "附買回票券及債券負債": "", "應付款項": "", "當期所得稅負債": "", "與待出售資產直接相關之負債": "", "存款及匯款": "", "應付金融債券": "", "應付公司債": "", "特別股負債": "", "其他金融負債": "", "負債準備"
- `03:20:16` /mopsfin_t187ap07_O_bd -> 200 rows=7 first=[{"出表日期": "1151227", "年度": "115", "季別": "3", "公司代號": "5864", "公司名稱": "致和證", "流動資產": "17515351.00", "非流動資產": "1639948.00", "資產總計": "19155299.00", "流動負債": "6144073.00", "非流動負債": "36398.00", "負債總計": "6180471.00", "股本": "5044901.00", "權益－具證券性質之虛擬通貨": "", "資本公積": "517177.00", "保留盈餘（或累積虧損）": "7285488.00", "其他權益": "127262.00", "庫藏股票": "", "歸屬於母公司業主權益合計": "", "共同控制下前手權益": "", "合併前非屬共同控制股權": "", "非控制權益": "", "權益總計": "12974828.00", "待註銷股本股數（單位：股）": "", "預收股款（權益項下）之約當發行股數（單位：股）": "0.00", "母公司暨子公司持有之母公司庫藏股股數（單位：股）": "0.00", "每股參考淨值": "25.72"}, {"出表日期": "1151227", "年度": "115", "季別": "3", "公司代號": "6015", "公司名稱": "宏遠證", "流動資產": "19059912.00", "非流動資產": "1780060.00", "資產總計": "20839972.00", "流動負債": "13402170.
- `03:21:47` /mopsfin_t187ap07_O_ci -> 200 rows=896 first=[{"Date": "1151227", "年度": "115", "季別": "3", "SecuritiesCompanyCode": "1240", "CompanyName": "茂生農經", "流動資產": "1208438.00", "非流動資產": "1033075.00", "資產總計": "2241513.00", "流動負債": "611160.00", "非流動負債": "52541.00", "負債總計": "663701.00", "股本": "464440.00", "權益─具證券性質之虛擬通貨": "", "資本公積": "144279.00", "保留盈餘": "837852.00", "其他權益": "69626.00", "庫藏股票": "", "歸屬於母公司業主之權益合計": "1516197.00", "共同控制下前手權益": "", "合併前非屬共同控制股權": "", "非控制權益": "61615.00", "權益總計": "1577812.00", "待註銷股本股數（單位：股）": "", "預收股款（權益項下）之約當發行股數（單位：股）": "0.00", "母公司暨子公司所持有之母公司庫藏股股數（單位：股）": "0.00", "每股參考淨值": "32.65"}, {"Date": "1151227", "年度": "115", "季別": "3", "SecuritiesCompanyCode": "1259", "CompanyName": "安心", "流動資產": "1681912.00", "非流動資產": "54
- `03:21:56` /mopsfin_t187ap07_O_fh -> 200 rows=1 first=[{"Date": "1151227", "Year": "", "Season": "", "SecuritiesCompanyCode": "", "CompanyName": "", "現金及約當現金": "", "存放央行及拆借金融同業": "", "透過損益按公允價值衡量之金融資產": "", "透過其他綜合損益按公允價值衡量之金融資產": "", "按攤銷後成本衡量之債務工具投資": "", "避險之衍生金融資產": "", "附賣回票券及債券投資": "", "應收款項－淨額": "", "當期所得稅資產": "", "待出售資產－淨額": "", " ": "", "貼現及放款－淨額": "", "保險合約資產及再保險合約資產－淨額": "", "採用權益法之投資－淨額": "", "受限制資產－淨額": "", "其他金融資產－淨額": "", "投資性不動產－淨額": "", "不動產及設備－淨額": "", "使用權資產－淨額": "", "無形資產－淨額": "", "遞延所得稅資產": "", "其他資產－淨額": "", "資產總額": "", "央行及金融同業存款": "", "央行及同業融資": "", "透過損益按公允價值衡量之金融負債": "", "避險之衍生金融負債": "", "附買回票券及債券負債": "", "應付商業本票－淨額": "", "應付款項": "", "當期所得稅負債": "", "與待出售資產直接相關之負債": "", "存款及匯款": "", "應付債券": "", "其他借款": "", "特別股負債": "", 
- `03:21:58` /mopsfin_t187ap07_O_ins -> 200 rows=1 first=[{"Date": "1100616", "Year": "", "Season": "", "SecuritiesCompanyCode": "", "CompanyName": "", "現金及約當現金": "", "應收款項": "", "本期所得稅資產": "", "待出售資產": "", "待分配予業主之資產（或處分群組）": "", "投資": "", "再保險合約資產": "", "不動產及設備": "", "使用權資產": "", "無形資產": "", "遞延所得稅資產": "", "其他資產": "", "分離帳戶保險商品資產": "", "資產總計": "", "短期債務": "", "應付款項": "", "本期所得稅負債": "", "與待出售資產直接相關之負債": "", "透過損益按公允價值衡量之金融負債": "", "避險之衍生金融負債": "", "應付債券": "", "特別股負債": "", "其他金融負債": "", "租賃負債": "", "保險負債": "", "具金融商品性質之保險契約準備": "", "外匯價格變動準備": "", "負債準備": "", "遞延所得稅負債": "", "其他負債": "", "分離帳戶保險商品負債": "", "負債總計": "", "股本": "", "權益─具證券性質之虛擬通貨": "", "資本公積": "", "保留盈餘": "", "其他權益": "", "庫藏股票": "", "歸屬於母公司業主之權益合計": "", "共同控制下前手權益": "", "合併前非屬共同控制股權": ""
- `03:22:00` /mopsfin_t187ap07_O_mim -> 200 rows=1 first=[{"Date": "1100616", "Year": "", "Season": "", "SecuritiesCompanyCode": "", "CompanyName": "", "流動資產": "", "非流動資產": "", "資產總計": "", "流動負債": "", "非流動負債": "", "負債總計": "", "股本": "", "權益－具證券性質之虛擬通貨": "", "資本公積": "", "保留盈餘": "", "其他權益": "", "庫藏股票": "", "歸屬於母公司業主之權益合計": "", "共同控制下前手權益": "", "非控制權益": "", "權益總額": "", "待註銷股本股數（單位：股）": "", "預收股款（權益項下）之約當發行股數（單位：股）": "", "母公司暨子公司所持有之母公司庫藏股股數（單位：股）": ""}]
- `03:22:02` /mopsfin_t187ap07_U_bd -> 200 rows=1 first=[{"出表日期": "1151227", "年度": "", "季別": "", "公司代號": "", "公司名稱": "", "流動資產": "", "非流動資產": "", "資產總計": "", "流動負債": "", "非流動負債": "", "負債總計": "", "股本": "", "權益－具證券性質之虛擬通貨": "", "資本公積": "", "保留盈餘（或累積虧損）": "", "其他權益": "", "庫藏股票": "", "歸屬於母公司業主權益合計": "", "共同控制下前手權益": "", "合併前非屬共同控制股權": "", "非控制權益": "", "權益總計": "", "待註銷股本股數（單位：股）": "", "預收股款（權益項下）之約當發行股數（單位：股）": "", "母公司暨子公司持有之母公司庫藏股股數（單位：股）": "", "每股參考淨值": ""}]
- `03:22:04` /mopsfin_t187ap07_U_ci -> 200 rows=49 first=[{"出表日期": "1151227", "年度": "115", "季別": "3", "公司代號": "2940", "公司名稱": "歐都納", "流動資產": "507068.00", "非流動資產": "792310.00", "資產總計": "1299378.00", "流動負債": "395598.00", "非流動負債": "311105.00", "負債總計": "706703.00", "股本": "251843.00", "權益─具證券性質之虛擬通貨": "", "資本公積": "37830.00", "保留盈餘": "307843.00", "其他權益": "-4841.00", "庫藏股票": "", "歸屬於母公司業主之權益合計": "592675.00", "共同控制下前手權益": "", "合併前非屬共同控制股權": "", "非控制權益": "", "權益總計": "592675.00", "待註銷股本股數（單位：股）": "", "預收股款（權益項下）之約當發行股數（單位：股）": "0.00", "母公司暨子公司所持有之母公司庫藏股股數（單位：股）": "0.00", "每股參考淨值": "23.53"}, {"出表日期": "1151227", "年度": "115", "季別": "3", "公司代號": "3595", "公司名稱": "山太士", "流動資產": "639149.00", "非流動資產": "452728.00", "資產總計": "1091877.00", "流動負債": "187558.00", "非流動負債":
- `03:22:06` /mopsfin_t187ap07_U_fh -> 200 rows=1 first=[{"出表日期": "1151227", "年度": "", "季別": "", "公司代號": "", "公司名稱": "", "現金及約當現金": "", "存放央行及拆借金融同業": "", "透過損益按公允價值衡量之金融資產": "", "透過其他綜合損益按公允價值衡量之金融資產": "", "按攤銷後成本衡量之債務工具投資": "", "避險之衍生金融資產": "", "附賣回票券及債券投資": "", "應收款項－淨額": "", "當期所得稅資產": "", "待出售資產－淨額": "", " ": "", "貼現及放款－淨額": "", "保險合約資產及再保險合約資產－淨額": "", "採用權益法之投資－淨額": "", "受限制資產－淨額": "", "其他金融資產－淨額": "", "投資性不動產－淨額": "", "不動產及設備－淨額": "", "使用權資產－淨額": "", "無形資產－淨額": "", "遞延所得稅資產": "", "其他資產－淨額": "", "資產總額": "", "央行及金融同業存款": "", "央行及同業融資": "", "透過損益按公允價值衡量之金融負債": "", "避險之衍生金融負債": "", "附買回票券及債券負債": "", "應付商業本票－淨額": "", "應付款項": "", "當期所得稅負債": "", "與待出售資產直接相關之負債": "", "存款及匯款": "", "應付債券": "", "其他借款": "", "特別股負債": "", "負債準備": "", "其他金融負債": "", "保險合
- `03:22:09` /mopsfin_t187ap07_U_ins -> 200 rows=1 first=[{"出表日期": "1150804", "年度": "", "季別": "", "公司代號": "", "公司名稱": "", " ": "", "現金及約當現金": "", "應收款項": "", "本期所得稅資產": "", "待出售資產": "", "待分配予業主之資產（或處分群組）": "", "透過損益按公允價值衡量之金融資產": "", "透過其他綜合損益按公允價值衡量之金融資產": "", "按攤銷後成本衡量之金融資產": "", "避險之金融資產": "", "採用權益法之投資－淨額": "", "其他金融資產－淨額": "", "投資性不動產": "", "放款": "", "保險合約資產": "", "再保險合約資產": "", "不動產及設備": "", "使用權資產": "", "無形資產": "", "遞延所得稅資產": "", "其他資產": "", "分離帳戶保險商品資產": "", "資產總計": "", "短期債務": "", "應付款項": "", "本期所得稅負債": "", "與待出售資產直接相關之負債": "", "透過損益按公允價值衡量之金融負債": "", "避險之衍生金融負債": "", "應付債券": "", "特別股負債": "", "其他金融負債": "", "負債準備": "", "租賃負債": "", "遞延所得稅負債": "", "其他負債": "", "負債總計": "", "股本": "", "權益─具證券性質之虛擬通貨": "", "資本公積": "", "保留盈餘": "", "其他權益": "", "庫藏股
- `03:22:11` /mopsfin_t187ap07_U_mim -> 200 rows=1 first=[{"出表日期": "1151227", "年度": "", "季別": "", "公司代號": "", "公司名稱": "", "流動資產": "", "非流動資產": "", "資產總計": "", "流動負債": "", "非流動負債": "", "負債總計": "", "股本": "", "權益－具證券性質之虛擬通貨": "", "資本公積": "", "保留盈餘": "", "其他權益": "", "庫藏股票": "", "歸屬於母公司業主之權益合計": "", "共同控制下前手權益": "", "非控制權益": "", "權益總額": "", "待註銷股本股數（單位：股）": "", "預收股款（權益項下）之約當發行股數（單位：股）": "", "母公司暨子公司所持有之母公司庫藏股股數（單位：股）": "", "每股參考淨值": ""}]
- `03:22:13` /mopsfin_t187ap07_U_basi -> 200 rows=1 first=[{"出表日期": "1151227", "年度": "", "季別": "", "公司代號": "", "公司名稱": "", "現金及約當現金": "", "存放央行及拆借銀行同業": "", "透過損益按公允價值衡量之金融資產": "", "透過其他綜合損益按公允價值衡量之金融資產": "", "按攤銷後成本衡量之債務工具投資": "", "避險之衍生金融資產淨額": "", "附賣回票券及債券投資淨額": "", "應收款項－淨額": "", "當期所得稅資產": "", "待出售資產－淨額": "", "待分配予業主之資產－淨額": "", "貼現及放款－淨額": "", "採用權益法之投資－淨額": "", "受限制資產－淨額": "", "其他金融資產－淨額": "", "保險合約資產": "", "再保險合約資產": "", "不動產及設備－淨額": "", "使用權資產－淨額": "", "投資性不動產投資－淨額": "", "無形資產－淨額": "", "遞延所得稅資產": "", "其他資產－淨額": "", "資產總額": "", "央行及銀行同業存款": "", "央行及同業融資": "", "透過損益按公允價值衡量之金融負債": "", "避險之衍生金融負債－淨額": "", "附買回票券及債券負債": "", "應付款項": "", "當期所得稅負債": "", "與待出售資產直接相關之負債": "", "存款及匯款": "", "應付金融債券": "", "應付公司債": "", "特別股負債": "", "其他金融負債": "", "負債準備"
- `03:22:23` /bond_ISSBD1_data -> 200 rows=203 first=[{"Date": "20261227", "IssuerCode": "G001", "IssuerName": "中央政府", "BondCode": "A90105", "BondType": "1", "SeriesNumber": "90-5", "TrancheNumber": "甲A", "IssueDate": "20010717", "MaturityDate": "20310717", "IssueAmount": "40000000000", "OutstandingAmount": "40000000000", "CouponRate": "3.625000", "InterestBasis": "1", "CouponFrequency": "1", "PaidFrequency": "1", "BondRatingAgency": "", "BondRating": "", "IssuerRatingAgency": "", "IssuerRating": "", "GuarantorRatingAgency": "", "GuarantorRating": "", "ListingCountry": "1", "PrincipalRepayment": "1", "PrincipalRepaymentDescription": "", "ShortName": "90央債甲5", "ListingDate": "20010717", "TenorYear": "30", "TenorMonth": "0", "ListingStatus": "6"
- `03:22:32` /bond_ISSBD2_data -> 200 rows=1 first=[{"Date": "20261227", "IssuerCode": "", "IssuerName": "", "BondCode": "", "BondType": "", "SeriesNumber": "", "TrancheNumber": "", "IssueDate": "", "MaturityDate": "", "IssueAmount": "", "OutstandingAmount": "", "CouponRate": "", "InterestBasis": "", "CouponFrequency": "", "PaidFrequency": "", "BondRatingAgency": "", "BondRating": "", "IssuerRatingAgency": "", "IssuerRating": "", "GuarantorRatingAgency": "", "GuarantorRating": "", "ListingCountry": "", "PrincipalRepayment": "", "PrincipalRepaymentDescription": "", "ShortName": "", "ListingDate": "", "TenorYear": "", "TenorMonth": "", "ListingStatus": "", "Guaranteed": "", "GuaranteeDescription": "", "PutOptionDate": "", "PutOptionPrice": "",
- `03:22:34` /bond_ISSBD3_data -> 200 rows=444 first=[{"Date": "20261227", "IssuerCode": "000024", "IssuerName": "東方匯理", "BondCode": "G14003", "BondType": "3", "SeriesNumber": "110-1", "TrancheNumber": "", "IssueDate": "20210510", "MaturityDate": "20280510", "IssueAmount": "1700000000", "OutstandingAmount": "1700000000", "CouponRate": "0.520000", "InterestBasis": "1", "CouponFrequency": "1", "PaidFrequency": "1", "BondRatingAgency": "", "BondRating": "", "IssuerRatingAgency": "穆迪(Moody's)", "IssuerRating": "A1", "GuarantorRatingAgency": "", "GuarantorRating": "", "ListingCountry": "1", "PrincipalRepayment": "1", "PrincipalRepaymentDescription": "", "ShortName": "P10匯理1", "ListingDate": "20210510", "TenorYear": "7", "TenorMonth": "0", "ListingS
- `03:22:45` /bond_ISSBD4_data -> 200 rows=1780 first=[{"Date": "20261227", "IssuerCode": "000930", "IssuerName": "華南永昌", "BondCode": "B92603", "BondType": "4", "SeriesNumber": "113", "TrancheNumber": "1", "IssueDate": "20241030", "MaturityDate": "20341030", "IssueAmount": "2000000000", "OutstandingAmount": "2000000000", "CouponRate": "2.500000", "InterestBasis": "1", "CouponFrequency": "1", "PaidFrequency": "1", "BondRatingAgency": "中華信評", "BondRating": "twA+", "IssuerRatingAgency": "中華信評", "IssuerRating": "twAA-", "GuarantorRatingAgency": "", "GuarantorRating": "", "ListingCountry": "1", "PrincipalRepayment": "1", "PrincipalRepaymentDescription": "", "ShortName": "P13永昌證1", "ListingDate": "20241030", "TenorYear": "10", "TenorMonth": "0", "Lis
- `03:23:02` /bond_ISSBD5_data -> 200 rows=418 first=[{"Date": "20261227", "IssuerCode": "00009815", "IssuerName": "史坦賽薾", "BondCode": "", "BondType": "5", "SeriesNumber": "115", "TrancheNumber": "1", "IssueDate": "20260309", "MaturityDate": "20360308", "IssueAmount": "2000000", "OutstandingAmount": "1500000", "CouponRate": "0.000000", "InterestBasis": "", "CouponFrequency": "0", "PaidFrequency": "0", "BondRatingAgency": "", "BondRating": "", "IssuerRatingAgency": "", "IssuerRating": "", "GuarantorRatingAgency": "", "GuarantorRating": "", "ListingCountry": "1", "PrincipalRepayment": "1", "PrincipalRepaymentDescription": "", "ShortName": "史坦私債一", "ListingDate": "", "TenorYear": "10", "TenorMonth": "0", "ListingStatus": "5", "Guaranteed": "2", "
- `03:23:07` /bond_ISSBD6_data -> 200 rows=30 first=[{"Date": "20261227", "IssuerCode": "1101", "IssuerName": "台泥", "BondCode": "XS2708323857", "BondType": "6", "SeriesNumber": "112", "TrancheNumber": "1", "IssueDate": "20231024", "MaturityDate": "20281024", "IssueAmount": "420000000", "OutstandingAmount": "2500000", "CouponRate": "0.000000", "InterestBasis": "", "CouponFrequency": "0", "PaidFrequency": "0", "BondRatingAgency": "", "BondRating": "", "IssuerRatingAgency": "", "IssuerRating": "", "GuarantorRatingAgency": "", "GuarantorRating": "", "ListingCountry": "5", "PrincipalRepayment": "1", "PrincipalRepaymentDescription": "", "ShortName": "TWCCB28", "ListingDate": "20231025", "TenorYear": "5", "TenorMonth": "0", "ListingStatus": "4", "Gu
- `03:23:09` /bond_ISSBD7_data -> 200 rows=1 first=[{"Date": "20261227", "IssuerCode": "", "IssuerName": "", "BondCode": "", "BondType": "", "SeriesNumber": "", "TrancheNumber": "", "IssueDate": "", "MaturityDate": "", "IssueAmount": "", "OutstandingAmount": "", "CouponRate": "", "InterestBasis": "", "CouponFrequency": "", "PaidFrequency": "", "BondRatingAgency": "", "BondRating": "", "IssuerRatingAgency": "", "IssuerRating": "", "GuarantorRatingAgency": "", "GuarantorRating": "", "ListingCountry": "", "PrincipalRepayment": "", "PrincipalRepaymentDescription": "", "ShortName": "", "ListingDate": "", "TenorYear": "", "TenorMonth": "", "ListingStatus": "", "Guaranteed": "", "GuaranteeDescription": "", "PutOptionDate": "", "PutOptionPrice": "",
- `03:23:11` /bond_ISSBD8_data -> 200 rows=1 first=[{"Date": "20261227", "IssuerCode": "", "IssuerName": "", "BondCode": "", "BondType": "", "SeriesNumber": "", "TrancheNumber": "", "IssueDate": "", "MaturityDate": "", "IssueAmount": "", "OutstandingAmount": "", "CouponRate": "", "InterestBasis": "", "CouponFrequency": "", "PaidFrequency": "", "BondRatingAgency": "", "BondRating": "", "IssuerRatingAgency": "", "IssuerRating": "", "GuarantorRatingAgency": "", "GuarantorRating": "", "ListingCountry": "", "PrincipalRepayment": "", "PrincipalRepaymentDescription": "", "ShortName": "", "ListingDate": "", "TenorYear": "", "TenorMonth": "", "ListingStatus": "", "Guaranteed": "", "GuaranteeDescription": "", "PutOptionDate": "", "PutOptionPrice": "",
- `03:23:12` /bond_ISSBD9_data -> 200 rows=1 first=[{"Date": "20261227", "IssuerCode": "", "IssuerName": "", "BondCode": "", "BondType": "", "SeriesNumber": "", "TrancheNumber": "", "IssueDate": "", "MaturityDate": "", "IssueAmount": "", "OutstandingAmount": "", "CouponRate": "", "InterestBasis": "", "CouponFrequency": "", "PaidFrequency": "", "BondRatingAgency": "", "BondRating": "", "IssuerRatingAgency": "", "IssuerRating": "", "GuarantorRatingAgency": "", "GuarantorRating": "", "ListingCountry": "", "PrincipalRepayment": "", "PrincipalRepaymentDescription": "", "ShortName": "", "ListingDate": "", "TenorYear": "", "TenorMonth": "", "ListingStatus": "", "Guaranteed": "", "GuaranteeDescription": "", "PutOptionDate": "", "PutOptionPrice": "",
- `03:23:14` /bond_ISSBD10_data -> 200 rows=207 first=[{"Date": "20261227", "IssuerCode": "2330", "IssuerName": "台積電", "BondCode": "F16801", "BondType": "4", "SeriesNumber": "109-1", "TrancheNumber": "", "IssueDate": "20200922", "MaturityDate": "20600922", "IssueAmount": "1000000000", "OutstandingAmount": "1000000000", "CouponRate": "2.700000", "InterestBasis": "1", "CouponFrequency": "1", "PaidFrequency": "1", "BondRatingAgency": "", "BondRating": "", "IssuerRatingAgency": "中華信評", "IssuerRating": "twAAA", "GuarantorRatingAgency": "", "GuarantorRating": "", "ListingCountry": "1", "PrincipalRepayment": "2", "PrincipalRepaymentDescription": "發行期間為40年，到期一次還本；惟本公司有提前贖回權，詳細內容請參閱發行辦法。", "ShortName": "P20TSMC1", "ListingDate": "20200922", "TenorYear":
- `03:23:16` /bond_ISSBD11_data -> 200 rows=1 first=[{"Date": "20261227", "IssuerCode": "E0075", "IssuerName": "BNS", "BondCode": "F09934", "BondName": "The Bank of Nova Scotia USD 30,000,000 Callable Floating Rate Notes due January 18, 2033", "ShortName": "P23BNS1", "BondType": "普通公司債(金融債券)", "IssueDate": "20230118", "MaturityDate": "20330118", "ListingDate": "20230118", "Denomination": "1000000", "Volume": "30", "IssueAmount": "30000000", "OutstandingAmount": "30000000", "Coupon": "0.0000", "Currency": "1", "CreditRating": "", "BookRuningManager": "N.A.", "Note": "Liquidity Provider: KGI Securities, Allen Chu 02-2181-8878", "ListedOnTPEx": "Y"}]
- `03:23:18` /tphd_index -> 200 rows=18 first=[{"Date": "1151201", "TPExHighDividendYieldIndex": "327.10", "TPExHighDividendYieldTotalReturnIndex": "589.19"}, {"Date": "1151202", "TPExHighDividendYieldIndex": "318.64", "TPExHighDividendYieldTotalReturnIndex": "573.96"}]
- `03:23:20` auctions: 200, 371 lines
- `03:23:20`   期別,發行日期,年期,公告發行額,實際發行額,總價款,溢(折)價,公告競標數額,投標數額,投標倍數,委託代售數額,票面利率,最低得標利率,最高得標利率,得標高低利差,加權平均利率
- `03:23:20`    94甲1,94.01.07,2,400,400,399.93,-0.07,399.632,854.3,2.14,0.368,1.375,1.2,1.384,0.184,1.322
- `03:23:20`    94甲2,94.01.24,5,400,400,399.53,-0.47,399.807,959.5,2.4,0.193,1.875,1.8,1.9,0.1,1.879
- `03:23:20`    94甲3,94.02.25,20,300,300,294.62,-5.38,299.94,665.5,2.22,0.06,2.375,2.3,2.49,0.19,2.475
- `03:23:20`    115乙4,115.10.19,2,200,200,199.9024216,-0.09757837,199.974,572,2.860371848,0.026,1.625,1.55,1.65,0.1,1.622
- `03:23:20`   115甲9,115.10.27,10,250,250,249.9775447,-0.02245529,249.973,459,1.836198309,0.027,2,1.8,2.001,0.201,1.958
- `03:23:20`   115甲10,115.11.04,30,150,150,149.4493125,-0.55068749,149.975,278,1.853642274,0.025,2.25,1.21,2.267,1.057,2.146
- `03:23:22` yield rows in the lists: 140
TVC:AT02Y alias=official-yields:at-2y-tv tvbars=None
TVC:AT10Y alias=None tvbars=None
TVC:AU02Y alias=rba tvbars=None
TVC:AU03Y alias=None tvbars=None
TVC:AU10Y alias=None tvbars=None
TVC:BE02Y alias=official-yields:be-2y-tv tvbars=None
TVC:BE10Y alias=None tvbars=None
TVC:BR10Y alias=official-yields:br-10y-tv tvbars=None
TVC:CA02Y alias=boc tvbars=None
TVC:CA10Y alias=None tvbars=None
TVC:CH02Y alias=official-yields:ch-2y-tv tvbars=None
TVC:CH03Y alias=official-yields:ch-3y-tv tvbars=None
TVC:CH10Y alias=None tvbars=None
TVC:CH30Y alias=None tvbars=None
TVC:CL10Y alias=official-yields:cl-10y-tv tvbars=None
TVC:CN01Y alias=official-yields:cn-1y-tv tvbars=None
TVC:CN02Y alias=official-yields:cn-2y-tv tvbars=None
TVC:CN05Y alias=official-yields:cn-5y-tv tvbars=None
TVC:CN10Y alias=official-yields:cn-10y-tv tvbars=None
TVC:CN30Y alias=None tvbars=None
TVC:DE01Y alias=official-yields:de-1y-tv tvbars=None
TVC:DE02Y alias=None tvbars=None
TVC:DE03MY alias=official-yields:de-3m-tv tvbars=None
TVC:DE05Y alias=official-yields:de-5y-tv tvbars=None
TVC:DE10Y alias=None tvbars=None
TVC:DE15Y alias=None tvbars=None
TVC:DE20Y alias=None tvbars=None
TVC:DE30Y alias=None tvbars=None
TVC:DK02Y alias=official-yields:dk-2y-tv tvbars=None
TVC:DK10Y alias=None tvbars=None
TVC:ES02Y alias=official-yields:es-2y-tv tvbars=None
TVC:ES10Y alias=official-yields:es-10y-tv tvbars=None
TVC:ES30Y alias=None tvbars=None
TVC:EU01MY alias=None tvbars=None
TVC:EU01Y alias=None tvbars=None
TVC:EU02Y alias=None tvbars=None
TVC:EU03MY alias=None tvbars=None
TVC:EU03Y alias=None tvbars=None
TVC:EU04Y alias=None tvbars=None
TVC:EU05Y alias=None tvbars=None
TVC:EU06MY alias=None tvbars=None
TVC:EU10Y alias=None tvbars=None
TVC:EU15Y alias=None tvbars=None
TVC:EU20Y alias=None tvbars=None
TVC:EU25Y alias=None tvbars=None
TVC:EU30Y alias=None tvbars=None
TVC:FI02Y alias=None tvbars=None
TVC:FI03Y alias=None tvbars=None
TVC:FI04Y alias=None tvbars=None
TVC:FI05Y alias=None tvbars=None
TVC:FI06Y alias=None tvbars=None
TVC:FI08Y alias=None tvbars=None
TVC:FI10Y alias=None tvbars=None
TVC:FI15Y alias=None tvbars=None
TVC:FI30Y alias=None tvbars=None
TVC:FR02Y alias=official-yields:fr-2y-tv tvbars=None
TVC:FR05Y alias=None tvbars=None
TVC:FR10Y alias=None tvbars=None
TVC:FR30Y alias=None tvbars=None
TVC:GB01MY alias=official-yields:gb-1m-tv tvbars=None
TVC:GB01Y alias=official-yields:gb-1y-tv tvbars=None
TVC:GB02Y alias=official-yields:gb-2y-tv tvbars=None
TVC:GB03MY alias=official-yields:gb-3m-tv tvbars=None
TVC:GB03Y alias=official-yields:gb-3y-tv tvbars=None
TVC:GB05Y alias=None tvbars=None
TVC:GB06MY alias=official-yields:gb-6m-tv tvbars=None
TVC:GB07Y alias=None tvbars=None
TVC:GB09Y alias=None tvbars=None
TVC:GB10Y alias=None tvbars=None
TVC:GB15Y alias=None tvbars=None
TVC:GB20Y alias=None tvbars=None
TVC:GB30Y alias=None tvbars=None
TVC:GB40Y alias=None tvbars=None
TVC:GB50Y alias=None tvbars=None
TVC:GR10Y alias=None tvbars=None
TVC:HK01MY alias=official-yields:hk-1m-tv tvbars=None
TVC:HK02Y alias=official-yields:hk-2y-tv tvbars=None
TVC:HK03Y alias=official-yields:hk-3y-tv tvbars=None
TVC:HK10Y alias=official-yields:hk-10y-tv tvbars=None
TVC:HK20Y alias=None tvbars=None
TVC:ID03Y alias=None tvbars=None
TVC:ID10Y alias=official-yields:id-10y-tv tvbars=None
TVC:IE02Y alias=None tvbars=None
TVC:IE10Y alias=None tvbars=None
TVC:IN02Y alias=None tvbars=None
TVC:IN10Y alias=None tvbars=None
TVC:IT01MY alias=official-yields:it-1m-tv tvbars=None
TVC:IT01Y alias=official-yields:it-1y-tv tvbars=None
TVC:IT02Y alias=None tvbars=None
TVC:IT03MY alias=official-yields:it-3m-tv tvbars=None
TVC:IT03Y alias=None tvbars=None
TVC:IT05Y alias=None tvbars=None
TVC:IT06MY alias=official-yields:it-6m-tv tvbars=None
TVC:IT10Y alias=official-yields:it-10y-tv tvbars=None
TVC:IT15Y alias=None tvbars=None
TVC:IT20Y alias=None tvbars=None
TVC:IT30Y alias=None tvbars=None
TVC:IT50Y alias=None tvbars=None
TVC:JP02Y alias=mof tvbars=None
TVC:JP03MY alias=official-yields:jp-3m-tv tvbars=None
TVC:JP10Y alias=None tvbars=None
TVC:JP20Y alias=None tvbars=None
TVC:JP30Y alias=None tvbars=None
TVC:JP40Y alias=None tvbars=None
TVC:KR02Y alias=official-yields:kr-2y-tv tvbars=None
TVC:KR10Y alias=None tvbars=None
TVC:NL02Y alias=official-yields:nl-2y-tv tvbars=None
TVC:NL10Y alias=None tvbars=None
TVC:NZ02Y alias=official-yields:nz-2y-tv tvbars=None
TVC:NZ10Y alias=None tvbars=None
TVC:PE10Y alias=None tvbars=None
TVC:PH02Y alias=official-yields:ph-2y-tv tvbars=None
TVC:PH10Y alias=None tvbars=None
TVC:PL02Y alias=None tvbars=None
TVC:PL10Y alias=None tvbars=None
TVC:PT02Y alias=None tvbars=None
TVC:PT10Y alias=None tvbars=None
TVC:RU10Y alias=None tvbars=None
TVC:SE02Y alias=official-yields:se-2y-tv tvbars=None
TVC:SE10Y alias=None tvbars=None
TVC:SG02Y alias=official-yields:sg-2y-tv tvbars=None
TVC:SG10Y alias=official-yields:sg-10y-tv tvbars=None
TVC:TR02Y alias=official-yields:tr-2y-tv tvbars=None
TVC:TR10Y alias=official-yields:tr-10y-tv tvbars=None
TVC:TW02Y alias=official-yields:tw-2y-tv tvbars=None
TVC:US01MY alias=None tvbars=None
TVC:US01Y alias=None tvbars=None
TVC:US02MY alias=None tvbars=None
TVC:US02Y alias=None tvbars=None
TVC:US03MY alias=None tvbars=None
TVC:US03Y alias=None tvbars=None
TVC:US05Y alias=None tvbars=None
TVC:US06MY alias=None tvbars=None
TVC:US07Y alias=None tvbars=None
TVC:US10Y alias=None tvbars=None
TVC:US20Y alias=None tvbars=None
TVC:US30Y alias=None tvbars=None
TVC:VN02Y alias=None tvbars=None
TVC:VN03Y alias=None tvbars=None
TVC:ZA10Y alias=None tvbars=None
- `03:23:22` ns-taiwan keys=['source', 'country', 'link', 'terms', 'series'] n=142
- `03:23:22`   EGA4M01.1 | Taiwan: Government bonds, all, issued | 425 [['1987-05-01', 20383.0]] .. [['2026-09-01', 25000.0], ['2026-10-01', 45000.0]]
- `03:23:22`   EGA4M01.11 | Taiwan: Central government bonds, outstanding | 474 [['1987-05-01', 88731.0]] .. [['2026-09-01', 6008013.0], ['2026-10-01', 6053013.0]]
- `03:23:22`   EGA4M01.3 | Taiwan: Government bonds, all, repaid | 432 [['1987-05-01', 2467.0]] .. [['2026-09-01', 90000.0], ['2026-10-01', 12500.0]]
- `03:23:22`   EGA4M01.5 | Taiwan: Government bonds, all, outstanding | 474 [['1987-05-01', 113260.0]] .. [['2026-09-01', 6160571.0], ['2026-10-01', 6193071.0]]
- `03:23:22`   EGA4M01.7 | Taiwan: Central government bonds, issued | 379 [['1987-05-01', 20000.0]] .. [['2026-09-01', 25000.0], ['2026-10-01', 45000.0]]
- `03:23:22`   EGA4M01.9 | Taiwan: Central government bonds, repaid | 399 [['1987-05-01', 2436.0]] .. [['2026-07-01', 60000.0], ['2026-09-01', 90000.0]]
- `03:23:22`   EG41M01.13 | Taiwan: Treasury bill rate, up to 91 days, primary market | 94 [['1988-04-01', 4.49]] .. [['2026-03-01', 1.244], ['2026-04-01', 1.298]]
- `03:23:22`   EG41M01.14 | Taiwan: Treasury bill rate, 92 to 182 days, primary market | 105 [['1987-09-01', 4.17]] .. [['2026-02-01', 1.276], ['2026-04-01', 1.3]]
- `03:23:22`   EG41M01.15 | Taiwan: Treasury bill rate, 183 to 364 days, primary market | 86 [['1987-09-01', 4.92]] .. [['2025-12-01', 1.219], ['2026-01-01', 1.256]]
- `03:23:22`   EG41M01.19 | Taiwan: Government bond repo rate, 1 to 30 days | 346 [['1998-01-01', 7.8]] .. [['2026-09-01', 1.372], ['2026-10-01', 1.369]]
- `03:23:22`   EG43M01.10 | Taiwan: Corporate bond issue yield, 5 years | 389 [['1987-09-01', 5.75]] .. [['2026-09-01', 2.295], ['2026-10-01', 2.289]]
- `03:23:22`   EG43M01.2 | Taiwan: Government bond issue yield, 5 years | 146 [['1987-05-01', 5.75]] .. [['2026-02-01', 1.341], ['2026-09-01', 1.82]]
- `03:23:22`   EG43M01.20 | Taiwan: 10 year government bond yield, secondary market | 372 [['1994-12-01', 7.24]] .. [['2026-09-01', 1.92], ['2026-10-01', 2.01]]
- `03:23:22`   EG43M01.4 | Taiwan: Government bond issue yield, 10 years | 170 [['1987-10-01', 5.75]] .. [['2026-08-01', 1.969], ['2026-10-01', 2.001]]
- `03:23:22` ns-taiwan-stats keys=['source', 'country', 'link', 'terms', 'series'] n=24
- `03:23:22` data/warm/official-yields/tw: 5 keys, tw: ['data/warm/official-yields/tw-10y-tv.json', 'data/warm/official-yields/tw-20y-tv.json', 'data/warm/official-yields/tw-2y-tv.json', 'data/warm/official-yields/tw-30y-tv.json', 'data/warm/official-yields/tw-5y-tv.json']
- `03:23:22` data/warm/official-yields/: 402 keys, tw: ['data/warm/official-yields/tw-10y-tv.json', 'data/warm/official-yields/tw-20y-tv.json', 'data/warm/official-yields/tw-2y-tv.json', 'data/warm/official-yields/tw-30y-tv.json', 'data/warm/official-yields/tw-5y-tv.json']
- `03:23:22` data/series-cache/official-yields: 0 keys, tw: []
- `03:23:22` world curves keys ['schema', 'generated_at', 'as_of', 'groups', 'names', 'lead', 'lines', 'curves', 'tests', 'recessions', 'carry', 'spx', 'late', 'count', 'build_notes', 'read', 'engine', 'version', 'notes', 'bands', 'sources'] taiwan [{"cc": "TW", "n": "Taiwan", "now": [[2, 1.46], [5, 1.771], [10, 1.922], [20, 2.133], [30, 2.33]], "ago": [], "src": ["TradingView daily close"]}]
