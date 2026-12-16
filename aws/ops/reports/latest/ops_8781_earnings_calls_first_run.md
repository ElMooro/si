## 1. deploy and schedule

**Status:** success  
**Duration:** 37.3s  
**Finished:** 2026-12-16T19:07:21+00:00  

## Log
- `19:06:44` deployed 2026-12-16T18:51:06.000+0000, 512 MB, 600 s
- `19:06:44` ✅ the engine is deployed
- `19:06:44` ✅ schedule cron(50 12 * * ? *) ENABLED
- `19:06:45` ✅ bucket schedule manifest: added justhodl-earnings-calls-daily (backup in the private bucket)
## 2. first run

- `19:07:21` ✅ the engine wrote data/earnings-calls.json
- `19:07:21` generated 2026-12-16T19:06:47.076862Z n=15 counts={'release': 4, 'announced': 0, 'last_quarter': 9, 'page_only': 2, 'unknown': 0} sec={'requests': 127, 'failed': 0} transcripts=172 seconds=26.5
- `19:07:21` ROW COST 2026-12-10 None sp=True mc=450.5 start=2026-12-10T22:00:00Z basis=release zone=PT status=ended web=https://investor.costco.com sec=909832/000090983226000181/costex9918-k121026.htm tr=https://www.fool.com/earnings/call-transcripts/2026/12/11/costco-cost-q1-2027-earnings-call-transcript/ name=Costco Wholesale Corp /New
- `19:07:21`    Q Press Release A conference call to discuss these results is scheduled for 2:00 pm (PT) today, December 10, 2026, and is available via a webcast on investor.costco.com (click “Events & Presentations”)
- `19:07:21` ROW CIEN 2026-12-10 None sp=True mc=38.9 start=None basis=page_only zone=None status=unknown web=https://www.ciena.com sec=936395/000093639522000049/a8-k2022q3earningsrelease.htm tr=https://www.fool.com/earnings/call-transcripts/2026/12/10/ciena-cien-q4-2026-earnings-call-transcript/ name=Ciena Corp
- `19:07:21` ROW ORCL 2026-12-14 None sp=True mc=341.9 start=2026-12-14T22:00:00Z basis=release zone=CT status=ended web=https://www.oracle.com/investor/ sec=1341439/000119312526495937/orcl-ex99_1.htm tr=https://www.fool.com/earnings/call-transcripts/2026/12/15/oracle-orcl-q2-2027-earnings-call-transcript/ name=Oracle Corp
- `19:07:21`    Q Earnings Conference Call and Webcast Oracle will hold a conference call and webcast today to discuss these results at 4:00 pm Central
- `19:07:21` ROW NDSN 2026-12-15 None sp=True mc=18.0 start=2026-12-16T13:30:00Z basis=release zone=ET status=ended web=https://investors.nordson.com sec=72331/000007233126000085/ndsn-20261213xex991.htm tr=None name=Nordson Corp
- `19:07:21`    Q Our fiscal 2027 outlook reflects our confidence in the business, and we believe we are well-positioned to deliver another year of strong, profitable growth.” Nordson management will provide additional
- `19:07:21` ROW JBL 2026-12-16 None sp=True mc=24.6 start=2026-12-16T13:30:00Z basis=release zone=ET status=ended web=https://investors.jabil.com sec=898293/000162828026079456/jbl-20261216ex991.htm tr=None name=Jabil Inc.
- `19:07:21`    Q Meeting and Replay Information: Jabil will hold a conference call today at 8:30 am ET to discuss its earnings for the first quarter of fiscal year 2027
- `19:07:21` ROW LEN 2026-12-16 None sp=True mc=17.2 start=2026-12-16T16:00:00Z basis=last_quarter zone=ET status=ended web=https://investors.lennar.com sec=920760/000162828026062287/ex991-2026831x8kq3.htm tr=None name=Lennar Corporation
- `19:07:21`    Q A conference call to discuss the Company’s third quarter earnings will be held at 11:00 am Eastern Time on Thursday, September 17, 2026
- `19:07:21` ROW MU 2026-12-17 None sp=True mc=875.7 start=None basis=page_only zone=None status=unknown web=https://investors.micron.com sec=723125/000072312526000018/a2026q4ex991-pressrelease.htm tr=None name=Micron Technology, Inc.
- `19:07:21` ROW ACN 2026-12-17 None sp=True mc=134.1 start=2026-12-17T13:00:00Z basis=last_quarter zone=ET status=upcoming web=None sec=1467373/000146737326000037/q4fy26earnings8-kexhibit.htm tr=None name=Accenture plc
- `19:07:21`    Q Business Outlook First Quarter Fiscal 2027 Outlook Revenues $18.95B – $19.60B Revenue Growth (Local Currency) 2% – 6% Foreign-Exchange Impact on Results approx. negative 1% Full Year Fiscal 2027 Outlo
- `19:07:21` ROW CTAS 2026-12-17 None sp=True mc=85.9 start=2026-12-17T15:00:00Z basis=last_quarter zone=ET status=upcoming web=https://www.Cintas.com sec=723254/000072325426000044/ex992026-8x31.htm tr=None name=Cintas Corporation
- `19:07:21`    Q Cintas will host a live webcast to review the fiscal 2027 first quarter results today at 10:00 am, Eastern Time
- `19:07:21` ROW NKE 2026-12-17 None sp=True mc=50.2 start=2026-12-17T22:00:00Z basis=last_quarter zone=PT status=upcoming web=http://investors.nike.com sec=320187/000032018726000184/q1fy27exhibit991er.htm tr=None name=NIKE, Inc.
- `19:07:21`    Q Conference Call NIKE, Inc. management will host a conference call beginning at approximately 2:00 pm PT on October 1, 2026, to review fiscal first quarter results
- `19:07:21` ROW GIS 2026-12-17 None sp=True mc=16.6 start=2026-12-17T13:00:00Z basis=last_quarter zone=ET status=upcoming web=https://www.generalmills.com/investors sec=40704/000162828026063141/a20260923ex99.htm tr=None name=General Mills, Inc.
- `19:07:21`    Q General Mills will issue pre-recorded management remarks today, September 23, 2026, at approximately 6:30 am Central time (7:30 am Eastern time) and will hold a live, webcasted question-and-answer ses
- `19:07:21` ROW FDS 2026-12-17 None sp=True mc=10.3 start=2026-12-17T14:00:00Z basis=last_quarter zone=ET status=upcoming web=None sec=1013237/000162828026063888/fdsq42026earningsrelease.htm tr=None name=FactSet Research Systems Inc.
- `19:07:21`    Q Conference Call Fourth Quarter 2026 Conference Call Details Date: Wednesday, September 30, 2026 Time: 9:00 am Eastern Time Participant Registration: FactSet Q4 2026 Earnings Call Registration Please r
- `19:07:21` ROW CCL 2026-12-18 None sp=True mc=38.2 start=2026-12-18T15:00:00Z basis=last_quarter zone=ET status=upcoming web=https://www.carnivalcorp.com sec=815097/000081509726000104/a20263qearningsrelease8-k.htm tr=None name=Carnival Corporation & plc
- `19:07:21`    Q Conference Call The company has scheduled a conference call with analysts at 10:00 am EDT today to discuss its earnings release
- `19:07:21` ROW DRI 2026-12-18 None sp=True mc=26.1 start=2026-12-18T13:30:00Z basis=last_quarter zone=ET status=upcoming web=https://investor.darden.com sec=940944/000094094426000032/exhibit991-q1fy27.htm tr=None name=Darden Restaurants, Inc.
- `19:07:21`    Q Investor Conference Call The Company will host a conference call today, Thursday, September 24, 2026 at 8:30 am ET to review its recent financial performance, which will be available via a live webcas
- `19:07:21` ROW PAYX 2026-12-22 None sp=True mc=37.7 start=2026-12-22T14:30:00Z basis=last_quarter zone=ET status=upcoming web=https://investor.paychex.com sec=723531/000072353126000004/payx-ex99_1.htm tr=None name=Paychex, Inc.
- `19:07:21`    Q With consideration of these impacts, we have updated our business outlook as follows: Fiscal Year 2027 Outlook Updates Total revenue growth 5% to 6% No change Management Solutions revenue growth 5% to
- `19:07:21` ✅ S&P 500 reporters listed: 15
- `19:07:21` ✅ S&P 500 calls with a start time: 13 of 15
- `19:07:21` ✅ S&P 500 calls with a webcast page: 13 of 15
- `19:07:21` ✅ the first row is an S&P 500 member
