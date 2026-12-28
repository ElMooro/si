"""Free lanes for watchlist ids no paid feed charts (justhodl-symdir 1.9.1).

Khalid 2026-12-13: "Anything free source or source thats already in my system that would feel any gap ... fill it up".
Three lanes, each serving the exact TradingView id with daily rows [date, o, h, l, c, vol] (o = h = l = c for a measure):

  breadth   USI:ADVN.US, USI:DECL.US, USI:UNCH.US, USI:ADVDEC.US, USI:UPVOL.US, USI:DNVOL.US, USI:TRIN.US,
            USI:YRHI.US, USI:YRLO.US, INDEX:MMTH, INDEX:MMFI
            from data/market-internals.json, which JustHodl already computes from every US stock's daily bar
            (Polygon grouped daily).  Whole-US counts by JustHodl's own rules (price >= $1 and some volume), so they
            track TradingView's figures but are not the exchange's own tally.
  finra     FINRA:<SYMBOL>_SHORT_VOLUME  from FINRA's public consolidated daily short volume files
            (cdn.finra.org/equity/regsho/daily/CNMSshvolYYYYMMDD.txt); each day's file is parsed once and kept
            under data/warm/free-lanes/finra-days/, each symbol's history under data/warm/free-lanes/finra/.
  coinmetrics  GLASSNODE: / INTOTHEBLOCK: on-chain ids whose measure Coin Metrics' free community API publishes
            (transactions, fees, supply, market cap, active addresses, transfer value, hash rate, drawdown from the
            high); Coin Metrics community data, CC BY-NC 4.0 (JustHodl is personal and non-commercial).
  fred      (v1.1, 2026-12-15) blank watchlist ids FRED carries under its own codes - Nasdaq daily index data
            (NASDAQ:<code> -> NASDAQ<code>), the Fed's H.10 dollar rates and crosses of them, US economic releases
            (with FRED's own transforms for monthly / yearly change), OECD inflation and interest rates, Cboe
            volatility closes.  Only ids listed in data/warm/free-lanes/fred-map.json (built by ops 7739 from exact
            code rules, never by name search), so a stock ticker never picks up an index.
  alias     (v1.2, 2026-12-15) blank watchlist ids that are the SAME instrument or series under another free
            source's code: an index or listing under its Yahoo (or FMP) spelling (EURONEXT:N100 -> ^N100, FTSE:NMX ->
            ^FTLC, DFM:DFMGI -> DFMGI.AE), read through JustHodl's own data proxy; a yearly economic figure from
            the World Bank or the IMF's DataMapper (ECONOMICS:AFUR -> World Bank SL.UEM.TOTL.NE.ZS for AFG).
            v1.3: a monthly or quarterly IMF series from symdir's reviewed IMF catalogue, read through
            imf_series (ECONOMICS:ALINTR -> MFS_IR ALB policy rate), added by ops 7990 from ops 7988's matches.
            v1.4 (ops 7999): China index provider CSI's own daily closes by official index code (SSE:000300 ->
            CSI 000300), Canada's, Australia's and Japan's 2-year government yields from the Bank of Canada, the
            Reserve Bank of Australia (updated weekly) and Japan's Ministry of Finance, and IMF World Economic
            Outlook figures from the IMF's SDMX service (WEO vintage named in the entry).
            v2.13 (2026-12-22): OTHERS, OTHERS.D, TOTALES and its share, and TOTAL3 reach back to 2017 from justhodl-alts-vs-btc's file.
            v2.13.1: CoinMarketCap's history rows are stamped 00:00 UTC, so each one is the close of the day before.
            v2.13.3: a route may count in 100 million (the unit of China's money tables).
            v2.13.4: a kept copy of an id that now reads another series is not served.
            v2.13.5: library_row: rows read from the library go before the directory's saved answer.
            v2.13.2: a listed value nobody trades at, or above bitcoin's, no longer counts among the largest coins.
            v2.12 (ops 10397-10398): ECONOMICS rows read justhodl-surprise-index's files (data/warm/free-lanes/
            econ-calendar/<ID>.json, listed in econ-calendar.json): the release dates and actual figures of FMP's
            economic calendar, banked by JustHodl since 2014, for rows whose figures equal TradingView's.
            v2.7 (ops 10361): a Yahoo entry marked "accum" (Yahoo answers only today's value for many index codes,
            e.g. FTSE Russell's under CODE.FGI) keeps each day's value in its bank and serves from the first day, so the
            row shows today's figure and its line grows a day at a time.
            v2.6 (ops 10334): kind "shiller" reads Robert Shiller's monthly S&P 500 table (Yale ie_data, through the
            public datasets/s-and-p-500 CSV): CAPE, P/E, trailing earnings, earnings yield and earnings growth, for
            the MULTPL:* rows.
            v2.5 (ops 10333): a "weo" entry may name flow "latest": the lane reads the newest WEO vintage listed on
            api.imf.org and keeps the years up to that vintage's year minus one (reported years, not forecasts), so
            the series moves to each new World Economic Outlook by itself.
            v2.4 (ops 10331): kind "cni" reads a Shenzhen 399xxx index's daily closes from its own index company,
            CNI (hq.cnindex.com.cn).  A Yahoo entry whose full-history read comes back with one or two bars (Yahoo answers
            period1=0 with a single bar for some exotic symbols, ops 10326) reads ten years instead.
            v2.3 (ops 10329): kind "ilo" reads one ILO indicator for one country (sex and age classes named in the
            entry) from ILO's own data service rplumber.ilo.org, e.g. unemployed persons, thousands, monthly.
            v2.2 (ops 10324): route / imfsdmx / dbnomics entries take an optional reviewed unit factor "scale"
            (1,000 or 1,000,000 ...) so a source in thousands of persons or million barrels a day reads in the
            units TradingView shows.
            v2.1 (ops 10323): CRYPTOCAP:TOTALES.D and TOTAL3ESBTC from CoinMarketCap totals; one coin's share of the
            market (CRYPTOCAP:USDC.D, DOGE.D, SHIB.D, CRV.D ...) = Coin Metrics market value / CoinMarketCap total;
            TradingView's per-exchange INDEX: breadth codes (ADVN/ADVQ/ADVA, DEC*, UNC*, ADD*, HIG*, LOW*, AVV*, DVC*,
            ADR* ratio) read the exchange breadth engine's USI: files; alias kind "cboeq" reads Cboe's own daily
            history file for any Cboe index symbol (cdn-api.cboe.com delayed_quotes/charts/historical).
            v2.0 (ops 10321+, Khalid 2026-12-18 "map all the free ones"): kind "route" reads another free series
            JustHodl's own series service already serves (oecd:, eia:, boe:, ecb:, fred: ...) through the data
            proxy; kind "imfsdmx" reads one series of any IMF statistics flow (monetary base, reserves, trade,
            labour ...) from the IMF's SDMX service; kind "dbnomics" reads one series from DBnomics' free API
            (national statistics offices and central banks it mirrors).  Each may carry transform yoy / mom / qoq
            (percent change on a year / on the previous observation / on three months) when TradingView prints the
            change and the source publishes the level.
            Only ids listed in data/warm/free-lanes/alias-map.json, which ops 7987 builds from pairs whose latest
            value equals TradingView's own latest value (and, for markets, whose names agree); never by name alone.
  indexbreadth  (v1.5, 2026-12-15) INDEX:<code><window> "<index> Stocks Above <N>-Day Average" for the S&P 500 and its
            sectors, S&P 100 / 400 / 600, Nasdaq 100, Dow, Russell 1000 / 2000 / 3000 and S&P 500 Value / Growth / ESG,
            from justhodl-index-breadth's files (data/warm/free-lanes/index-breadth/<ID>.json): JustHodl's count over
            today's members and the Polygon end-of-day bank, labelled as such.  Also INDEX:MNTH / MOTH / MPTH, the
            all-US percent above the 200-day average one session, one week and one month back (INDEX:MMTH shifted).
            v1.6 (2026-12-16): also the ids justhodl-exchange-breadth writes into the same folder (its summary
            data/warm/free-lanes/exchange-breadth.json): per-exchange USI counts (USI:ADVN.NY, USI:YRHI.NQ,
            USI:VOLD, USI:TVOL ...) and INDEX:MM<window> / INDEX:NC<window> (all-US and Nasdaq Composite percent
            above N-day averages) from the whole-market day files.  A breadth id above whose market-internals series
            is too short (USI:YRHI.US needs a year) falls through to these files.
  cmcglobal (v1.6) CRYPTOCAP:BTC.D / ETH.D / TOTAL2 / TOTAL3 and, from early November 2026 on, STABLE.C.D / TOTALDEFI /
            TOTALDEFI.D / TOTALES / TOTAL2ES / TOTAL3ES from CoinMarketCap's whole-market figures that JustHodl's
            provider bank keeps (data/warm/provider-bank/cmc/global-metrics-historical/ since 2013, plus its daily
            pulls).  CoinMarketCap's own figure, or simple arithmetic on it (TOTAL3 = total less bitcoin and ether),
            labelled as such: TradingView counts its own coin list, so the values are close but not the same.

            v2.8 (ops 10370, Khalid Dec 20 "The economic figures fred and ecb should have"): kinds "oecdsdmx" (one
            series of any OECD SDMX flow: business surveys, production, retail, prices, leading indicators) and
            "bissdmx" (one series of any BIS flow: policy rates, central bank total assets), and the troy-ounce
            factors (3.11034768e-05 ounces -> tonnes, 31.1034768 million ounces -> tonnes) for gold reserves;
            v2.8.3: 8.886707657142857e-07, gold valued at SDR 35 an ounce (IMF International Liquidity) -> tonnes.

            v2.9: CRYPTOCAP:OTHERS / TOTALE50 / TOTALE100 and their .D shares: CoinMarketCap's total less the summed
            market values of the 10 / 50 / 100 largest coins in the provider bank's daily listings (banked per day in
            free-lanes/cmc-topn.json.gz); history only as far back as the bank keeps listings.

Every lane returns None when it has nothing, so the caller moves on to its next source.
"""
from concurrent.futures import ThreadPoolExecutor
import os
from datetime import date, datetime, timedelta, timezone
import gzip
import io
import json
import re
import time
import urllib.parse
import urllib.request

VERSION = "free-lanes.v2.14.4"   # v2.14.4: kind okx (the exchange's own public daily candles for a pair)
# v2.14.3   # v2.14.3: the nasdaqgiw and euronext rows get their label and provider (a missing label stopped them answering)
# v2.14.2   # v2.14.2: Euronext history read a year at a time (its file holds two years at most)
# v2.14.1   # v2.14.1: kind euronext (the index or listing's own daily history CSV at live.euronext.com, personal use)
# v2.14.0   # v2.14.0: kind nasdaqgiw (Nasdaq Global Index Watch daily history, personal use), POL price and MATIC on-chain from Coin Metrics (ops 10726)
# v2.13.6   # v2.13.6: CRYPTOCAP:BTC / CRYPTOCAP:ETH from Coin Metrics market cap (equal to TradingView within 0.07% at the same moment, ops 10721)
ROOT = "data/warm/free-lanes/"
FRESH_S = 6 * 3600
UA = {"User-Agent": "Mozilla/5.0 (JustHodl personal research)"}

# ---------------------------------------------------------------- breadth
INTERNALS = "data/market-internals.json"
BREADTH = {
    "USI:ADVN.US": ("ADVANCERS", 1.0, "US advancing issues (JustHodl count over every US stock)"),
    "USI:DECL.US": ("DECLINERS", 1.0, "US declining issues (JustHodl count over every US stock)"),
    "USI:UNCH.US": ("UNCHANGED", 1.0, "US unchanged issues (JustHodl count over every US stock)"),
    "USI:ADVDEC.US": ("ADV-DEC", 1.0, "US advancing minus declining issues (JustHodl count)"),
    "USI:UPVOL.US": ("UP_VOLUME", 1e6, "US volume in advancing issues (shares, JustHodl count)"),
    "USI:DNVOL.US": ("DOWN_VOLUME", 1e6, "US volume in declining issues (shares, JustHodl count)"),
    "USI:TRIN.US": ("TRIN", 1.0, "US Arms index, TRIN (JustHodl count)"),
    "USI:YRHI.US": ("NEW_HIGHS", 1.0, "US stocks at a new high over the last year (JustHodl count)"),
    "USI:YRLO.US": ("NEW_LOWS", 1.0, "US stocks at a new low over the last year (JustHodl count)"),
    "INDEX:MMTH": ("PCT_ABOVE_200DMA", 1.0, "Percent of US stocks above their 200-day average (JustHodl count)"),
    "INDEX:MMFI": ("PCT_ABOVE_50DMA", 1.0, "Percent of US stocks above their 50-day average (JustHodl count)"),
}

IB_ROOT = ROOT + "index-breadth/"
_IB_ID = re.compile(r"^(INDEX:[A-Z0-9]{2}(FD|TW|FI|OH|OF|TH)|USI:[A-Z]{2,8}(\.[A-Z]{2})?)$")
# v2.11: other four-letter INDEX: codes the breadth engines write (MYHP, NYDZ, MAHC ...) are read only when a summary lists them
_IB_ID4 = re.compile(r"^(INDEX:[A-Z0-9]{3,4}|BITFINEX:[A-Z]{6,10}(LONGS|SHORTS))$")   # market-stats bank: Bitfinex positions
# v2.12: watchlist ECONOMICS rows from the banked FMP economic calendar (justhodl-surprise-index 1.1.0 writes them)
EC_ROOT = ROOT + "econ-calendar/"
EC_SUMMARY = ROOT + "econ-calendar.json"
_EC_ID = re.compile(r"^ECONOMICS:[A-Z0-9]{3,20}$")
IB_SUMMARIES = ("index-breadth.json", "exchange-breadth.json", "market-stats.json")   # 2.11: + justhodl-market-stats-bank
# TradingView's lagged copies of INDEX:MMTH: id -> (sessions back, label)
MM_LAGS = {"INDEX:MNTH": (1, "previous session"), "INDEX:MOTH": (5, "one week earlier"), "INDEX:MPTH": (21, "one month earlier")}


# TradingView's per-exchange INDEX: breadth codes (last letter N = NYSE, Q = Nasdaq, A = NYSE American) are the same
# counts the exchange breadth engine writes under USI: ids; a pair is a ratio of the two on each date
_EXL = {"N": "NY", "Q": "NQ", "A": "AM"}
IB_ALIAS = {}
for _x, _g in _EXL.items():
    IB_ALIAS.update({"INDEX:ADV" + _x: ("USI:ADVN." + _g,), "INDEX:DEC" + _x: ("USI:DECL." + _g,),
                     "INDEX:UNC" + _x: ("USI:UNCH." + _g,), "INDEX:ADD" + _x: ("USI:ADVDEC." + _g,),
                     "INDEX:HIG" + _x: ("USI:YRHI." + _g,), "INDEX:LOW" + _x: ("USI:YRLO." + _g,),
                     "INDEX:AVV" + _x: ("USI:UPVOL." + _g,), "INDEX:DVC" + _x: ("USI:DNVOL." + _g,),
                     "INDEX:ADR" + _x: ("USI:ADVN." + _g, "USI:DECL." + _g)})
EXL_NAME = {"NY": "NYSE", "NQ": "Nasdaq", "AM": "NYSE American", "ET": "US-listed ETF", "US": "US", "DJ": "Dow"}
# v2.10 (Khalid 2026-12-20 16:32 "read what those tickers are even supposed to be"): TradingView's other spellings of the
# same exchange counts, named by its own symbol search (ops 10381): Barchart's NSH*/QSH*/ASH* issue codes and NVL*/QVL*/AVL*
# volume codes, AVR* volume ratios, and the USI: totals.  ("-" = first minus second; "trin" = Arms index from four counts.)
for _p, _g in (("N", "NY"), ("Q", "NQ"), ("A", "AM")):
    IB_ALIAS.update({"INDEX:%sSHU" % _p: ("USI:ADVN." + _g,), "INDEX:%sSHD" % _p: ("USI:DECL." + _g,),
                     "INDEX:%sSHF" % _p: ("USI:ADVDEC." + _g,), "INDEX:%sSHR" % _p: ("USI:ADVN." + _g, "USI:DECL." + _g),
                     "INDEX:%sVLU" % _p: ("USI:UPVOL." + _g,), "INDEX:%sVLD" % _p: ("USI:DNVOL." + _g,),
                     "INDEX:%sVLR" % _p: ("USI:UPVOL." + _g, "USI:DNVOL." + _g),
                     "INDEX:AVR%s" % _p: ("USI:UPVOL." + _g, "USI:DNVOL." + _g)})
IB_ALIAS.update({"USI:ADV": ("USI:ADVN.NY",), "USI:DECL": ("USI:DECL.NY",), "USI:ADD": ("USI:ADVDEC.NY",),
                 "USI:ISSUQ": ("USI:ADVDEC.NQ",), "USI:ADVDECV.US": ("USI:UPVOL.US", "USI:DNVOL.US", "-"),
                 "USI:VOLDA": ("USI:UPVOL.AM", "USI:DNVOL.AM", "-"),
                 "USI:TRIN.NY": ("USI:ADVN.NY", "USI:DECL.NY", "USI:UPVOL.NY", "USI:DNVOL.NY", "trin"),
                 "USI:TRIN.NQ": ("USI:ADVN.NQ", "USI:DECL.NQ", "USI:UPVOL.NQ", "USI:DNVOL.NQ", "trin")})
# v2.11: Barchart's ETF breadth codes (exchange breadth engine 1.1.0, group ET), Nasdaq lows, US highs minus lows and the
# dotted USI percent codes TradingView spells with an extra dot
IB_ALIAS.update({"INDEX:ADVE": ("USI:ADVN.ET",), "INDEX:DECE": ("USI:DECL.ET",), "INDEX:UNCE": ("USI:UNCH.ET",),
                 "INDEX:ADDE": ("USI:ADVDEC.ET",), "INDEX:ADRE": ("USI:ADVN.ET", "USI:DECL.ET"),
                 "INDEX:AVVE": ("USI:UPVOL.ET",), "INDEX:DVCE": ("USI:DNVOL.ET",), "INDEX:AVRE": ("USI:UPVOL.ET", "USI:DNVOL.ET"),
                 "INDEX:HIGE": ("USI:YRHI.ET",), "INDEX:LOWE": ("USI:YRLO.ET",), "INDEX:MAHE": ("USI:YRHI.ET",),
                 "INDEX:MALE": ("USI:YRLO.ET",), "INDEX:M5HE": ("USI:HIWK.ET",), "INDEX:M1HE": ("USI:HIMO.ET",),
                 "INDEX:M3HE": ("USI:HIQT.ET",), "INDEX:M6HE": ("USI:HIHY.ET",), "INDEX:MYHE": ("USI:YTDHI.ET",),
                 "INDEX:MYLE": ("USI:YTDLO.ET",), "INDEX:MYLQ": ("USI:YTDLO.NQ",), "INDEX:MYHQ": ("USI:YTDHI.NQ",),
                 "INDEX:MALQ": ("USI:YRLO.NQ",), "INDEX:MAHQ": ("USI:YRHI.NQ",), "INDEX:NALO": ("USI:YRLO.NQ",),
                 "INDEX:HLUS": ("USI:YRHI.US", "USI:YRLO.US", "-"),
                 "USI:PCT.HI.US": ("USI:PCTHI.US",), "USI:PCT.LO.US": ("USI:PCTLO.US",),
                 "USI:PCT.HI.DJ": ("USI:PCTHI.DJ",), "USI:PCT.LO.DJ": ("USI:PCTLO.DJ",)})


def ib_alias(s3, bucket, tv_id):
    """INDEX:ADVN-style codes read from the exchange breadth files; a pair is a ratio (INDEX:ADR*, volume ratios), a pair
    marked "-" a difference, four counts marked "trin" the Arms index (advancing / declining issues over up / down volume)."""
    t = (tv_id or "").upper()
    spec = IB_ALIAS.get(t)
    if not spec:
        return None
    how = spec[-1] if spec[-1] in ("-", "trin") else "ratio"
    ids = spec[:-1] if how != "ratio" else spec
    docs = [index_breadth(s3, bucket, x) for x in ids]
    if not all(docs):
        return None
    if len(docs) == 1:
        out = dict(docs[0])
        out["fmp_symbol"] = "index-breadth:%s as %s" % (ids[0], t)
        return out
    cols = [{r[0]: r[4] for r in d["ohlc"]} for d in docs]
    pts = []
    for day in sorted(cols[0]):
        v = [c.get(day) for c in cols]
        if any(x is None for x in v):
            continue
        if how == "-":
            pts.append((day, v[0] - v[1]))
        elif how == "trin":
            if v[1] and v[2] and v[3]:
                pts.append((day, round((v[0] / v[1]) / (v[2] / v[3]), 4)))
        elif v[1]:
            pts.append((day, round(v[0] / v[1], 4)))
    if len(pts) < 20:
        return None
    g = ids[0].rsplit(".", 1)[1]
    ex = EXL_NAME.get(g, "US")
    vol = ids[0].startswith("USI:UPVOL")
    if how == "-" and ids[0].startswith("USI:YRHI"):
        name, unit = "%s new 52-week closing highs minus new lows (JustHodl count)" % ex, "issues"
        how_txt = "issues at a new 52-week closing high minus issues at a new low each session"
    elif how == "-":
        name, unit = "%s up volume minus down volume (JustHodl count)" % ex, "shares"
        how_txt = "volume in advancing issues minus volume in declining issues each session"
    elif how == "trin":
        name, unit = "%s Arms index, TRIN (JustHodl count)" % ex, "ratio"
        how_txt = "advancing over declining issues, divided by up volume over down volume, each session"
    elif vol:
        name, unit = "%s up volume over down volume ratio (JustHodl count)" % ex, "ratio"
        how_txt = "volume in advancing issues over volume in declining issues each session"
    else:
        name, unit = "%s advance/decline ratio (advancing over declining issues, JustHodl count)" % ex, "ratio"
        how_txt = "advancing issues over declining issues each session"
    out = _doc(_rows(pts), docs[0]["source"], "JustHodl breadth", "index-breadth:%s %s %s" % (ids[0], how, ids[1]),
               "JustHodl count: %s; tracks the vendor's figure but is not it" % how_txt)
    out["name"] = name
    out["unit"] = unit
    return out


def _ib_key(tv_id):
    t = (tv_id or "").upper()
    return IB_ROOT + t.replace(":", "__") + ".json" if (_IB_ID.match(t) or _IB_ID4.match(t)) else None


# ---------------------------------------------------------------- CoinMarketCap whole-market figures
CMC_ROOT = "data/warm/provider-bank/cmc/"
# id -> (how, label, unit)
CMC_IDS = {
    "CRYPTOCAP:TOTAL": ("total", "Crypto market value, all coins (CoinMarketCap)", "US dollars"),
    "CRYPTOCAP:BTC.D": ("btc_d", "Bitcoin's share of the crypto market (CoinMarketCap)", "percent"),
    "CRYPTOCAP:ETH.D": ("eth_d", "Ether's share of the crypto market (CoinMarketCap)", "percent"),
    "CRYPTOCAP:TOTAL2": ("alt", "Crypto market value without bitcoin (CoinMarketCap)", "US dollars"),
    "CRYPTOCAP:TOTAL3": ("total3", "Crypto market value without bitcoin and ether (CoinMarketCap total less both shares)", "US dollars"),
    "CRYPTOCAP:STABLE.C.D": ("stable_d", "Stablecoins' share of the crypto market (CoinMarketCap)", "percent"),
    "CRYPTOCAP:TOTALDEFI": ("defi", "DeFi market value (CoinMarketCap)", "US dollars"),
    "CRYPTOCAP:TOTALDEFI.D": ("defi_d", "DeFi's share of the crypto market (CoinMarketCap)", "percent"),
    "CRYPTOCAP:TOTALES": ("total_es", "Crypto market value without stablecoins (CoinMarketCap)", "US dollars"),
    "CRYPTOCAP:TOTAL2ES": ("alt_es", "Crypto market value without bitcoin and stablecoins (CoinMarketCap)", "US dollars"),
    "CRYPTOCAP:TOTAL3ES": ("total3_es", "Crypto market value without bitcoin, ether and stablecoins (CoinMarketCap)", "US dollars"),
    "CRYPTOCAP:TOTALES.D": ("total_es_d", "Share of the crypto market outside stablecoins (CoinMarketCap)", "percent"),
    # v2.9: the market less its 10 / 50 / 100 largest coins, from the provider bank's daily CoinMarketCap listings
    "CRYPTOCAP:OTHERS": ("others", "Crypto market value without the 10 largest coins (CoinMarketCap)", "US dollars"),
    "CRYPTOCAP:OTHERS.D": ("others_d", "Share of the crypto market outside the 10 largest coins (CoinMarketCap)", "percent"),
    "CRYPTOCAP:TOTALE50": ("e50", "Crypto market value without the 50 largest coins (CoinMarketCap)", "US dollars"),
    "CRYPTOCAP:TOTALE50.D": ("e50_d", "Share of the crypto market outside the 50 largest coins (CoinMarketCap)", "percent"),
    "CRYPTOCAP:TOTALE100": ("e100", "Crypto market value without the 100 largest coins (CoinMarketCap)", "US dollars"),
    "CRYPTOCAP:TOTALE100.D": ("e100_d", "Share of the crypto market outside the 100 largest coins (CoinMarketCap)", "percent"),
    "CRYPTOCAP:TOTAL3ESBTC": ("total3_es_btc", "Crypto market value without bitcoin, ether and stablecoins, divided by bitcoin's (CoinMarketCap)", "ratio"),
}
# one coin's share of the whole crypto market: Coin Metrics' market value of the coin over CoinMarketCap's total
COIN_SHARE = {"CRYPTOCAP:USDC.D": ("usdc", "USD Coin"), "CRYPTOCAP:DOGE.D": ("doge", "Dogecoin"),
              "CRYPTOCAP:SHIB.D": ("shib_eth", "Shiba Inu"), "CRYPTOCAP:CRV.D": ("crv", "Curve DAO"),
              "CRYPTOCAP:MATIC.D": ("matic|pol", "Polygon (MATIC, POL since September 2024)")}
_CMCG = {"t": 0.0, "days": None}


def _cmc_stamp_day(ts):
    """The day a CoinMarketCap history row closes.  The rows are stamped 00:00 UTC, the end of the day before: bitcoin's share
    times the total equals bitcoin's market value at the previous day's close within 0.05%, and is 1% off on the stamped day."""
    ts = str(ts)
    day = ts[:10]
    return (date.fromisoformat(day) - timedelta(days=1)).isoformat() if ts[11:16] == "00:00" else day


def _cmc_days(s3, bucket):
    """{date: {total, alt, btc_d, eth_d, stable, defi}} from the provider bank's CoinMarketCap files, cached 6 hours."""
    if _CMCG["days"] is not None and time.time() - _CMCG["t"] < FRESH_S:
        return _CMCG["days"]
    days = {}

    def take(day, q):
        usd = (q.get("quote") or {}).get("USD") or {}
        row = days.setdefault(day, {})
        for k, v in (("total", usd.get("total_market_cap")), ("alt", usd.get("altcoin_market_cap")),
                     ("btc_d", q.get("btc_dominance")), ("eth_d", q.get("eth_dominance")),
                     ("stable", usd.get("stablecoin_market_cap", q.get("stablecoin_market_cap"))),
                     ("defi", usd.get("defi_market_cap", q.get("defi_market_cap")))):
            if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0:
                row[k] = float(v)
    doc, _ = _get(s3, bucket, CMC_ROOT + "global-metrics-historical/latest.json.gz")
    for q in (((doc or {}).get("data") or {}).get("quotes") or []) if isinstance((doc or {}).get("data"), dict) else []:
        if isinstance(q, dict) and len(str(q.get("timestamp") or "")) >= 10:
            take(_cmc_stamp_day(q["timestamp"]), q)
    keys = []
    try:
        tok = None
        while True:
            kw = {"Bucket": bucket, "Prefix": CMC_ROOT + "global-metrics/daily/"}
            if tok:
                kw["ContinuationToken"] = tok
            r = s3.list_objects_v2(**kw)
            keys += [o["Key"] for o in r.get("Contents") or [] if o["Key"].endswith(".json.gz")]
            if not r.get("IsTruncated"):
                break
            tok = r.get("NextContinuationToken")
    except Exception:  # noqa: BLE001
        keys = []

    def one(k):
        d, _ = _get(s3, bucket, k)
        return (d or {}).get("data")
    with ThreadPoolExecutor(max_workers=16) as pool:
        for data in pool.map(one, sorted(keys)):
            if isinstance(data, dict) and len(str(data.get("last_updated") or "")) >= 10:
                take(str(data["last_updated"])[:10], data)
    try:
        for d, v in _cmc_topn(s3, bucket).items():
            days.setdefault(d, {}).update(v)
    except Exception:  # noqa: BLE001
        pass
    _CMCG.update({"t": time.time(), "days": days})
    return days


CMC_TOPN_KEY = ROOT + "cmc-topn.json.gz"
TOPN_V = 2                                                   # days summed before v2.13.2 are summed once more


def _cmc_topn(s3, bucket, cap=90):
    """{day: {"t10", "t50", "t100"}}: summed market values of the 10 / 50 / 100 largest coins in the provider bank's daily
    CoinMarketCap listings (listings-latest/daily/<day>.json.gz).  Days already summed are kept in a small bank, so each
    listing file is read once; at most `cap` new days a call."""
    bank, _ = _get(s3, bucket, CMC_TOPN_KEY)
    have = dict((bank or {}).get("days") or {})
    keys, tok = [], None
    while True:
        kw = {"Bucket": bucket, "Prefix": CMC_ROOT + "listings-latest/daily/"}
        if tok:
            kw["ContinuationToken"] = tok
        r = s3.list_objects_v2(**kw)
        keys += [o["Key"] for o in r.get("Contents") or [] if o["Key"].endswith(".json.gz")]
        if not r.get("IsTruncated"):
            break
        tok = r.get("NextContinuationToken")
    todo = [k for k in sorted(keys) if re.match(r"^\d{4}-\d{2}-\d{2}$", k.rsplit("/", 1)[-1][:-8]) and
            (have.get(k.rsplit("/", 1)[-1][:-8]) or {}).get("v") != TOPN_V][-cap:]

    def one(k):
        doc, _ = _get(s3, bucket, k)
        rows = (doc or {}).get("data") if isinstance(doc, dict) else doc
        caps, btc = [], None
        for c in rows or []:
            u = ((c.get("quote") or {}).get("USD") or {}) if isinstance(c, dict) else {}
            v, vol = u.get("market_cap"), u.get("volume_24h")
            if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0:
                if c.get("id") == 1:
                    btc = float(v)
                # v2.13.2: over $500M that nobody trades (a token whose supply was typed in wrong) is not a market value
                if v > 5e8 and isinstance(vol, (int, float)) and vol < v * 1e-6:
                    continue
                caps.append(float(v))
        if btc:
            caps = [v for v in caps if v <= btc]
        caps.sort(reverse=True)
        if len(caps) < 100:
            return None, None
        return k.rsplit("/", 1)[-1][:-8], {"t10": sum(caps[:10]), "t50": sum(caps[:50]), "t100": sum(caps[:100]), "n": len(caps), "v": TOPN_V,
                                           "r50": sum(caps[50:]), "r100": sum(caps[100:])}
    if todo:
        with ThreadPoolExecutor(max_workers=8) as pool:
            for d, v in pool.map(one, todo):
                if d:
                    have[d] = v
        _put(s3, bucket, CMC_TOPN_KEY, {"days": have, "lane": VERSION})
    return have


def _cmc_value(how, r):
    tot, alt, bd, ed, st, df = (r.get(k) for k in ("total", "alt", "btc_d", "eth_d", "stable", "defi"))
    if how in ("btc_d", "eth_d"):
        return r.get(how)
    if how == "alt":
        return alt
    if how == "total":
        return tot
    if how == "defi":
        return df
    if not tot:
        return None
    if how == "total3":
        return tot * (1 - (bd + ed) / 100.0) if bd and ed else None
    if how == "stable_d":
        return 100.0 * st / tot if st else None
    if how == "defi_d":
        return 100.0 * df / tot if df else None
    if how == "total_es":
        return tot - st if st else None
    if how == "alt_es":
        return alt - st if st and alt else None
    if how == "total3_es":
        return tot * (1 - (bd + ed) / 100.0) - st if st and bd and ed else None
    if how == "total_es_d":
        return 100.0 * (tot - st) / tot if st else None
    if how in ("e50", "e50_d", "e100", "e100_d") and (r.get("n") or 0) >= 1000 and r.get("r" + how.split("_")[0][1:]):
        rest = r["r" + how.split("_")[0][1:]]                   # v2.9.1: the listing's own tail, one snapshot; the market
        return rest if not how.endswith("_d") else 100.0 * rest / tot   # total less the top 100 swings sign within 0.3%
    if how in ("others", "others_d", "e50", "e50_d", "e100", "e100_d"):
        top = r.get({"others": "t10", "e50": "t50", "e100": "t100"}[how.split("_")[0]])
        if not top or top >= tot:
            return None
        return (tot - top) if not how.endswith("_d") else 100.0 * (tot - top) / tot
    if how == "total3_es_btc":
        return (tot * (1 - (bd + ed) / 100.0) - st) / (tot * bd / 100.0) if st and bd and ed else None
    return None


CMC_LONG_KEY = "data/warm/alts-vs-btc/cryptocap.json.gz"


def _cmc_long(s3, bucket, how):
    """[(day, value)] since 2017 for OTHERS, OTHERS.D, TOTALES, the stablecoin share and TOTAL3, worked out by justhodl-alts-vs-btc from the
    ten largest coins of each day; used only before CoinMarketCap's own days begin."""
    if how == "total_es_d":
        return [(d, 100.0 - v) for d, v in _cmc_long(s3, bucket, "stable_d")]
    if how not in ("others", "others_d", "total_es", "stable_d", "total3"):
        return []
    if _CMCG.get("long") is None or time.time() - _CMCG.get("long_t", 0) > FRESH_S:
        doc, _ = _get(s3, bucket, CMC_LONG_KEY)
        _CMCG.update({"long": (doc or {}).get("days") or {}, "long_t": time.time()})
    return [(str(r[0])[:10], float(r[1])) for r in _CMCG["long"].get(how) or [] if isinstance(r, (list, tuple)) and len(r) == 2 and r[1] is not None]


def cmc_global(s3, bucket, tv_id):
    spec = CMC_IDS.get((tv_id or "").upper())
    if not spec:
        return None
    how, label, unit = spec
    days = _cmc_days(s3, bucket)
    pts = []
    for d in sorted(days):
        v = _cmc_value(how, days[d])
        if v is not None and v == v:
            pts.append((d, round(v, 4) if unit == "percent" else round(v, 6) if unit == "ratio" else round(v)))
    own = {d for d, _ in pts}                                  # the long record fills the days before and between CoinMarketCap's own
    pts = sorted([(d, round(v, 4) if unit == "percent" else round(v)) for d, v in _cmc_long(s3, bucket, how) if d not in own] + pts)
    if len(pts) < 20:
        return None
    out = _doc(_rows(pts), "CoinMarketCap whole-market figures kept in JustHodl's provider bank", "CoinMarketCap",
               "cmc:global-metrics " + how,
               "CoinMarketCap's own figure or arithmetic on it; TradingView counts its own coin list, so values are close but not the same")
    out["name"] = label
    out["unit"] = unit
    return out


def coin_share(s3, bucket, tv_id):
    """Coin market value (Coin Metrics, free community API) as a percent of CoinMarketCap's total, on days both have;
    banked 6 hours under coinshare/."""
    t = (tv_id or "").upper()
    spec = COIN_SHARE.get(t)
    if not spec:
        return None
    key = ROOT + "coinshare/" + t.replace(":", "__") + ".json.gz"
    bank, lm = _get(s3, bucket, key)
    if bank and lm and (time.time() - lm.timestamp()) < FRESH_S and len(bank.get("ohlc") or []) >= 20:
        return bank
    asset, coin = spec
    caps = {}
    for a in asset.split("|"):              # 2.11: a renamed coin (MATIC -> POL) reads the old asset first, the new one after it
        try:
            for d, v in _cm_series(a, "CapMrktCurUSD"):
                caps.setdefault(d, v)
        except Exception:  # noqa: BLE001
            continue
    days = _cmc_days(s3, bucket)
    pts = []
    for d in sorted(caps):
        tot = (days.get(d) or {}).get("total")
        if tot and caps[d] > 0:
            pts.append((d, round(100.0 * caps[d] / tot, 6)))
    if len(pts) < 20:
        return bank if bank and len(bank.get("ohlc") or []) >= 20 else None
    out = _doc(_rows(pts), "Coin Metrics market value over CoinMarketCap's whole-market total", "Coin Metrics + CoinMarketCap",
               "cm:%s CapMrktCurUSD / cmc total" % asset.replace("|", "+"),
               "JustHodl's arithmetic: two providers, so values are close to TradingView's, not the same")
    out["name"] = "%s's share of the crypto market" % coin
    out["unit"] = "percent"
    try:
        _put(s3, bucket, key, out)
    except Exception:  # noqa: BLE001
        pass
    return out


# ---------------------------------------------------------------- coin metrics
CM = "https://community-api.coinmetrics.io/v4/timeseries/asset-metrics"
# measure -> (Coin Metrics metric names to try in order, transform, label)
CM_MEASURE = {
    "TXS": (["TxCnt"], None, "transactions per day"),
    "TXSPS": (["TxCnt"], "per_second", "transactions per second (daily average)"),
    "TOTALTXFEES": (["FeeTotNtv"], None, "total fees paid (native units)"),
    "SUPPLY": (["SplyCur"], None, "supply"),
    "MARKETCAP": (["CapMrktCurUSD"], None, "market cap (USD)"),
    "ACTIVEADDRESSES": (["AdrActCnt"], None, "active addresses"),
    "ADDRESSES": (["AdrBalCnt"], None, "addresses holding a balance"),
    "TOTALVOLUMEUSD": (["TxTfrValAdjUSD", "TxTfrValUSD"], None, "transfer value (USD)"),
    "TOTALVOLUME": (["TxTfrValAdjNtv", "TxTfrValNtv"], None, "transfer value (native units)"),
    "TXVOLUMEUSD": (["TxTfrValAdjUSD", "TxTfrValUSD"], None, "transfer value (USD)"),
    "TXVOLUME": (["TxTfrValAdjNtv", "TxTfrValNtv"], None, "transfer value (native units)"),
    "MEANVOLUMEUSD": (["TxTfrValMeanUSD"], None, "mean transfer (USD)"),
    "MEDIANVOLUMEUSD": (["TxTfrValMedUSD"], None, "median transfer (USD)"),
    "MEANVOLUME": (["TxTfrValMeanNtv"], None, "mean transfer (native units)"),
    "MEDIANVOLUME": (["TxTfrValMedNtv"], None, "median transfer (native units)"),
    "HASHRATE": (["HashRate"], None, "hash rate (TH/s)"),
    "ATHDRAWDOWN": (["PriceUSD", "ReferenceRateUSD"], "drawdown", "drawdown from the all-time high (%)"),
    "PRICEUSD": (["PriceUSD", "ReferenceRateUSD"], None, "price (USD)"),
}
CM_ASSET = {"BTC": "btc", "ETH": "eth", "USDT": "usdt", "USDC": "usdc", "MATIC": "matic_eth", "CRV": "crv"}   # v2.14.0: Coin Metrics names the ERC-20 MATIC matic_eth
CM_PREFIX = ("GLASSNODE:", "INTOTHEBLOCK:")
# v2.13.6: TradingView's bitcoin and ether market value are price x circulating supply; Coin Metrics' daily CapMrktCurUSD
# read at the same moment agreed within 0.07%, daily closes within 0.3% (ops 10721, 2026-12-23)
CM_SAME = {"CRYPTOCAP:BTC": ("btc", "MARKETCAP"), "CRYPTOCAP:ETH": ("eth", "MARKETCAP"),
           "CRYPTO:POLYGUSD": ("pol_eth", "PRICEUSD")}   # v2.14.0: POL (formerly MATIC) price, 0.0557 against TradingView 0.05573 (ops 10725/10726)


def _cm_parts(tv_id):
    t = (tv_id or "").upper()
    if t in CM_SAME:
        return CM_SAME[t]
    if not t.startswith(CM_PREFIX):
        return None
    body = t.split(":", 1)[1]
    asset, _, measure = body.partition("_")
    if asset not in CM_ASSET or measure not in CM_MEASURE:
        return None
    return CM_ASSET[asset], measure


def _finra_symbol(tv_id):
    t = (tv_id or "").upper()
    if t.startswith("FINRA:") and t.endswith("_SHORT_VOLUME"):
        s = t[len("FINRA:"):-len("_SHORT_VOLUME")]
        if s and len(s) <= 12 and all(ch.isalnum() or ch in ".-" for ch in s):
            return s
    return None


FRED_MAP = ROOT + "fred-map.json"
_FN = {"t": 0.0, "map": None}


def _fred_map():
    """tv id -> {"terms": [[FRED series, exponent, units], ...], "name": ...}; reread from S3 every 10 minutes."""
    if _FN["map"] is None or time.time() - _FN["t"] > 600:
        try:
            import boto3
            o = boto3.client("s3").get_object(Bucket=os.environ.get("S3_BUCKET", "justhodl-dashboard-live"), Key=FRED_MAP)
            _FN["map"] = {str(k).upper(): v for k, v in (json.loads(o["Body"].read()).get("map") or {}).items()}
        except Exception:  # noqa: BLE001
            _FN["map"] = _FN["map"] or {}
        _FN["t"] = time.time()
    return _FN["map"]


def _fred_entry(tv_id):
    e = _fred_map().get((tv_id or "").upper())
    return e if isinstance(e, dict) and e.get("terms") else None


ALIAS_MAP = ROOT + "alias-map.json"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
_AM = {"t": 0.0, "map": None}
_YAHOO_SYM = re.compile(r"^[A-Za-z0-9.=^\-]{1,20}$")
# route targets: provider ids of JustHodl's own series service only (lower-case provider prefix), never a TradingView id,
# so a route can never point back into this lane
_ROUTE = re.compile(r"^(fred|oecd|eia|ecb|boe|bis|bisfx|imf|eurostat|worldbank|boj|statcan|nyfed|ofr|ofr-fsi|treasury|census|"
                    r"bls|official-yields|ustpar|cboeindex|regionalfed|te):[A-Za-z0-9_.,@:\-]{2,200}$")
# v2.10: a series the provider-series engine built (lib:<provider>/<id>, e.g. lib:occ/equity.cboe.pcr, OCC's daily put/call)
_ROUTE_LIB = re.compile(r"^lib:[a-z0-9\-]{2,40}/[A-Za-z0-9_.,@:\-]{1,200}$")


# reviewed in code, not in the S3 map: official free files for ids no other free feed carries (VSTOXX from STOXX's own
# history file, VIX futures front month built from Cboe's own per-contract settlement files)
BUILTIN_ALIAS = {
    "STOXX:V2TX": {"kind": "stoxx", "code": "V2TX", "name": "Euro Stoxx 50 volatility (VSTOXX)",
                   "why": "STOXX's own daily VSTOXX history file"},
    "CBOE:VX1!": {"kind": "cboe_vx", "root": "VX", "name": "VIX futures, front month (continuous)",
                  "why": "Cboe's own daily settlements, front monthly contract, rolled the day after each expiry"},
}


def _alias_map():
    """tv id -> {"kind": "yahoo" | "worldbank" | "imfdm", ...}; reread from S3 every 10 minutes."""
    if _AM["map"] is None or time.time() - _AM["t"] > 600:
        try:
            import boto3
            o = boto3.client("s3").get_object(Bucket=os.environ.get("S3_BUCKET", "justhodl-dashboard-live"), Key=ALIAS_MAP)
            _AM["map"] = {str(k).upper(): v for k, v in (json.loads(o["Body"].read()).get("map") or {}).items()}
        except Exception:  # noqa: BLE001
            _AM["map"] = _AM["map"] or {}
        _AM["t"] = time.time()
    return _AM["map"]


def _alias_get(tv_id):
    t = (tv_id or "").upper()
    return BUILTIN_ALIAS.get(t) or _alias_map().get(t)


def _alias_entry(tv_id):
    e = _alias_get(tv_id)
    if not isinstance(e, dict):
        return None
    k = e.get("kind")
    if k in ("yahoo", "fmp") and _YAHOO_SYM.match(str(e.get("symbol") or "")):
        return e
    if k in ("worldbank", "imfdm") and re.match(r"^[A-Z]{3}$", str(e.get("iso3") or "")) and \
            re.match(r"^[A-Za-z0-9_.]{2,40}$", str(e.get("ind") or "")):
        return e
    if k == "imf" and re.match(r"^[A-Z_]{2,12}:[A-Z0-9_.]{3,80}$", str(e.get("key") or "")):
        try:
            import imf_series                                     # only keys in the reviewed IMF catalogue
            imf_series.definition("imf:" + e["key"])
        except Exception:  # noqa: BLE001
            return None
        return e
    if k == "csi" and re.match(r"^[0-9A-Z]{6}$", str(e.get("code") or "")):
        return e
    if k == "stoxx" and re.match(r"^[A-Z0-9]{2,12}$", str(e.get("code") or "")):
        return e
    if k == "nasdaqgiw" and re.match(r"^[A-Z0-9_.]{2,20}$", str(e.get("id") or "")):
        return e
    if k == "euronext" and re.match(r"^[A-Z]{2}[A-Z0-9]{9}[0-9]$", str(e.get("isin") or "")) and re.match(r"^X[A-Z]{3}$", str(e.get("mic") or "")):
        return e
    if k == "okx" and re.match(r"^[A-Z0-9]{2,12}-(USDT|USDC|USD|BTC|ETH)$", str(e.get("inst") or "")):
        return e
    if k == "cni" and re.match(r"^39\d{4}$", str(e.get("code") or "")):
        return e
    if k == "cboe_vx" and e.get("root") == "VX":
        return e
    if k == "cboeq" and re.match(r"^[A-Z0-9]{2,12}$", str(e.get("symbol") or "")):
        return e
    if k in ("boc", "rba", "mof") and str(e.get("series") or "") in OFFICIAL_YIELDS.get(k, {}):
        return e
    if k == "shiller" and e.get("field") in SHILLER_FIELDS and e.get("freq", "M") in ("M", "Q", "Y") and \
            e.get("month", 1) in (1, 12):
        return e
    if e.get("transform") not in (None, "", "yoy", "mom", "qoq", "chg"):
        return None
    if e.get("scale") not in (None, 1, 1000, 1000000, 1000000000, 100000000, 0.001, 0.000001, 3.11034768e-05, 31.1034768, 8.886707657142857e-07):
        return None
    if k == "route" and (_ROUTE.match(str(e.get("target") or "")) or _ROUTE_LIB.match(str(e.get("target") or ""))):
        return e
    if k == "imfsdmx" and re.match(r"^[A-Z][A-Z0-9_]{1,30}$", str(e.get("flow") or "")) and \
            re.match(r"^\d{1,3}\.\d{1,3}\.\d{1,3}$", str(e.get("ver") or "")) and \
            re.match(r"^[A-Z0-9_]+(\.[A-Z0-9_]+){1,8}$", str(e.get("key") or "")):
        return e
    if k == "oecdsdmx" and re.match(r"^OECD(\.[A-Z]{2,6}){1,3},DSD_[A-Z0-9_]{2,30}@DF_[A-Z0-9_]{2,40},\d{1,2}\.\d{1,2}$", str(e.get("flow") or "")) and \
            re.match(r"^[A-Z0-9_]+(\.[A-Z0-9_]*){1,12}$", str(e.get("key") or "")):
        return e
    if k == "bissdmx" and re.match(r"^WS_[A-Z0-9_]{2,30}$", str(e.get("flow") or "")) and \
            re.match(r"^\d{1,2}\.\d{1,2}$", str(e.get("ver") or "1.0")) and \
            re.match(r"^[A-Z0-9_]+(\.[A-Z0-9_]+){1,10}$", str(e.get("key") or "")):
        return e
    if k == "dbnomics" and re.match(r"^[A-Za-z0-9_\-]{1,40}$", str(e.get("provider") or "")) and \
            re.match(r"^[A-Za-z0-9_\-.@]{1,60}$", str(e.get("dataset") or "")) and \
            re.match(r"^[A-Za-z0-9_\-.:]{1,160}$", str(e.get("series") or "")) and ".." not in str(e.get("series")):
        return e
    if k == "ilo" and re.match(r"^[A-Z0-9_]{3,40}_[MQA]$", str(e.get("indicator") or "")) and \
            re.match(r"^[A-Z]{3}$", str(e.get("ref_area") or "")) and \
            re.match(r"^SEX_[A-Z]{1,3}$", str(e.get("sex") or "SEX_T")) and \
            re.match(r"^[A-Z0-9_]{2,40}$", str(e.get("classif1") or "AGE_YTHADULT_YGE15")):
        return e
    if k == "weo" and (re.match(r"^IMF\.RES,WEO_20\d\d_(APR|OCT)_VINTAGE,1\.0\.0$", str(e.get("flow") or ""))
                       or e.get("flow") == "latest") and \
            re.match(r"^[A-Z]{3}$", str(e.get("iso3") or "")) and re.match(r"^[A-Z_]{2,30}$", str(e.get("ind") or "")):
        return e
    return None


# Robert Shiller's monthly S&P composite data (Yale, ie_data), as the public datasets/s-and-p-500 CSV carries it
SHILLER_CSV = "https://raw.githubusercontent.com/datasets/s-and-p-500/main/data/data.csv"
SHILLER_FIELDS = {"cape": "cyclically adjusted P/E (CAPE, PE10)", "pe": "P/E on trailing 12-month earnings",
                  "earnings": "trailing 12-month earnings per share", "eyield": "earnings yield, %",
                  "egrowth": "earnings growth on a year, %", "real_egrowth": "real (CPI-adjusted) earnings growth on a year, %"}


def _shiller_points(e):
    """[(date, value)] from Shiller's monthly table: field per SHILLER_FIELDS, sampled monthly (M), at quarter ends
    (Q: Mar/Jun/Sep/Dec) or once a year (Y: the January row, or December when month=12)."""
    import csv
    st, raw = _http(SHILLER_CSV, timeout=60)
    mon = {}
    for r in csv.DictReader(io.StringIO(raw.decode("utf-8-sig", "replace"))):
        d = str(r.get("Date") or "")[:10]
        if not re.match(r"^\d{4}-\d{2}-\d{2}$", d):
            continue
        def f(c):
            try:
                return float(r.get(c) or "")
            except ValueError:
                return None
        mon[d[:7]] = {"p": f("SP500"), "e": f("Earnings"), "re": f("Real Earnings"), "cape": f("PE10")}
    keys = sorted(mon)
    fld, out = e["field"], []
    for ym in keys:
        r = mon[ym]
        v = None
        if fld == "cape":
            v = r["cape"]
        elif fld == "earnings":
            v = r["e"]
        elif fld in ("pe", "eyield") and r["p"] and r["e"]:
            v = r["p"] / r["e"] if fld == "pe" else r["e"] / r["p"] * 100
        elif fld in ("egrowth", "real_egrowth"):
            prev = mon.get("%04d-%s" % (int(ym[:4]) - 1, ym[5:7])) or {}
            c, b = (r["e"], prev.get("e")) if fld == "egrowth" else (r["re"], prev.get("re"))
            if c is not None and b:
                v = (c / b - 1) * 100
        if v is None:
            continue
        m = int(ym[5:7])
        if e.get("freq", "M") == "Q" and m % 3:
            continue
        if e.get("freq") == "Y" and m != int(e.get("month", 1)):
            continue
        out.append((ym + "-01", round(v, 6)))
    return out


# official 2-year yields: source -> series -> (csv url or api, column, label)
OFFICIAL_YIELDS = {
    "boc": {"BD.CDN.2YR.DQ.YLD": "Bank of Canada 2-year benchmark bond yield"},
    "rba": {"FCMYGBAG2D": "Reserve Bank of Australia 2-year government bond yield (table F2, updated weekly)"},
    "mof": {"2Y": "Japan Ministry of Finance 2-year JGB yield"},
}


def handles(tv_id):
    t = (tv_id or "").upper()
    return t in BREADTH or t in MM_LAGS or t in CMC_IDS or t in COIN_SHARE or (t in IB_ALIAS and all(_ib_known(x) for x in IB_ALIAS[t] if x not in ("-", "trin"))) or bool(_ib_key(t) and _ib_known(t)) or _ec_known(t) or bool(_finra_symbol(t)) or bool(_cm_parts(t)) or bool(_fred_entry(t)) or bool(_alias_entry(t))


_IBS = {"t": 0.0, "ids": None}
_ECS = {"t": 0.0, "ids": None}


def _ec_known(tv_id):
    """ECONOMICS ids justhodl-surprise-index wrote from its calendar bank (summary reread every 10 minutes)."""
    t = (tv_id or "").upper()
    if not _EC_ID.match(t):
        return False
    if _ECS["ids"] is None or time.time() - _ECS["t"] > 600:
        ids = None
        try:
            import boto3
            o = boto3.client("s3").get_object(Bucket=os.environ.get("S3_BUCKET", "justhodl-dashboard-live"), Key=EC_SUMMARY)
            ids = {str(k).upper() for k in (json.loads(o["Body"].read()).get("ids") or {})}
        except Exception:  # noqa: BLE001
            pass
        _ECS["ids"] = ids if ids is not None else (_ECS["ids"] or set())
        _ECS["t"] = time.time()
    return t in _ECS["ids"]


def _ib_known(tv_id):
    """Ids justhodl-index-breadth or justhodl-exchange-breadth wrote (their summaries), reread every 10 minutes; ids
    neither wrote are not claimed."""
    if _IBS["ids"] is None or time.time() - _IBS["t"] > 600:
        ids = set()
        try:
            import boto3
            s3 = boto3.client("s3")
            for name in IB_SUMMARIES:
                try:
                    o = s3.get_object(Bucket=os.environ.get("S3_BUCKET", "justhodl-dashboard-live"), Key=ROOT + name)
                    ids |= {str(k).upper() for k in (json.loads(o["Body"].read()).get("ids") or {})}
                except Exception:  # noqa: BLE001
                    continue
        except Exception:  # noqa: BLE001
            pass
        _IBS["ids"] = ids or _IBS["ids"] or set()
        _IBS["t"] = time.time()
    return tv_id.upper() in _IBS["ids"]


# ---------------------------------------------------------------- storage helpers
def _get(s3, bucket, key):
    try:
        o = s3.get_object(Bucket=bucket, Key=key)
        raw = o["Body"].read()
        if key.endswith(".gz"):
            raw = gzip.decompress(raw)
        return json.loads(raw), o.get("LastModified")
    except Exception:  # noqa: BLE001
        return None, None


def _put(s3, bucket, key, doc):
    raw = json.dumps(doc, separators=(",", ":")).encode()
    if key.endswith(".gz"):
        raw = gzip.compress(raw)
    s3.put_object(Bucket=bucket, Key=key, Body=raw, ContentType="application/json", CacheControl="no-store")


def _http(url, timeout=40):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as h:
        return h.status, h.read()


def _http_h(url, headers, timeout=40):
    req = urllib.request.Request(url, headers=dict(UA, **headers))
    with urllib.request.urlopen(req, timeout=timeout) as h:
        return h.status, h.read()


GIW = "https://indexes.nasdaqomx.com/Index/HistoryData"


def _giw_points(index_id, first_year=1990):
    """{date: (open, high, low, close)} for one Nasdaq Global Index Watch index, read in five-year pieces (newest first) until a
    piece comes back empty."""
    out, y = {}, datetime.now(timezone.utc).year
    while y >= first_year:
        a, b = max(first_year, y - 4), y
        body = urllib.parse.urlencode({"id": index_id, "startDate": "%d-01-01T00:00:00.000" % a, "endDate": "%d-12-31T00:00:00.000" % b,
                                       "timeOfDay": "EOD"}).encode()
        req = urllib.request.Request(GIW, data=body, headers=dict(UA, **{"Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
                                                                         "X-Requested-With": "XMLHttpRequest",
                                                                         "Referer": "https://indexes.nasdaqomx.com/Index/History/" + index_id}))
        with urllib.request.urlopen(req, timeout=60) as h:
            j = json.loads(h.read())
        got = 0
        for r in j.get("aaData") or []:
            d, v = str(r.get("TradeDate") or r.get("TimeStamp") or "")[:10], r.get("Value")
            if re.match(r"^\d{4}-\d{2}-\d{2}$", d) and isinstance(v, (int, float)):
                hi, lo = r.get("High"), r.get("Low")
                hi = hi if isinstance(hi, (int, float)) and hi >= v else v
                lo = lo if isinstance(lo, (int, float)) and 0 < lo <= v else v
                out[d] = (v, hi, lo, v)
                got += 1
        if not got:
            break
        y = a - 1
    return out


EURONEXT = "https://live.euronext.com/en/ajax/AwlHistoricalPrice/getFullDownloadAjax/%s-%s?"


def _euronext_points(isin, mic, first_year=1990):
    """{date: (open, high, low, close)} from Euronext's history download (semicolon file, newest first).  The file holds at most two
    years, so it is read a year at a time, newest first, until two years in a row come back empty."""
    out, y, empty = {}, datetime.now(timezone.utc).year, 0
    while y >= first_year and empty < 2:
        a, b = y, y
        q = urllib.parse.urlencode({"format": "csv", "decimal_separator": ".", "date_form": "d/m/Y", "op": "", "adjusted": "Y", "base100": "",
                                    "startdate": "%d-01-01" % a, "enddate": "%d-12-31" % b})
        st, raw = _http(EURONEXT % (isin, mic) + q, timeout=60)
        got = 0
        for line in raw.decode("utf-8-sig", "replace").splitlines():
            f = line.split(";")
            m = re.match(r"^(\d{2})/(\d{2})/(\d{4})$", f[0].strip()) if f else None
            if not m or len(f) < 6:
                continue
            try:
                o, h, l, c = float(f[1] or 0), float(f[2] or 0), float(f[3] or 0), float(f[5] or f[4])
            except ValueError:
                continue
            if c <= 0:
                continue
            o = o if o > 0 else c
            out["%s-%s-%s" % (m.group(3), m.group(2), m.group(1))] = (o, max(h, c, o), min(l, c, o) if l > 0 else min(c, o), c)
            got += 1
        empty = 0 if got else empty + 1
        y = a - 1
    return out


OKX = "https://www.okx.com/api/v5/market/history-candles?instId=%s&bar=1Dutc&limit=100"


def _okx_rows(inst, pages=40):
    """[[date, open, high, low, close, volume]] from OKX's own public daily candles (UTC days), paged back 100 days at a time
    until the exchange has no older day.  The forming day (confirm "0") is left out."""
    out, after = {}, None
    for _ in range(pages):
        st, raw = _http(OKX % inst + ("&after=%d" % after if after else ""), timeout=40)
        j = json.loads(raw or b"{}")
        rows = j.get("data") or [] if str(j.get("code")) == "0" else []
        if not rows:
            break
        for r in rows:
            ts = int(r[0])
            if str(r[8] if len(r) > 8 else "1") != "1":
                continue
            c = float(r[4])
            if c > 0:
                d = datetime.fromtimestamp(ts / 1000, timezone.utc).strftime("%Y-%m-%d")
                out[d] = [d, float(r[1]) or c, float(r[2]) or c, float(r[3]) or c, c, float(r[5] or 0)]
        after = min(int(r[0]) for r in rows)
        if len(rows) < 100:
            break
    return [out[d] for d in sorted(out)]


def _rows_ohlc(pts):
    return [[d, o, h, l, c, 0] for d, (o, h, l, c) in sorted(pts.items())]


def _rows(points, vols=None):
    vols = vols or {}
    return [[d, v, v, v, v, vols.get(d, 0)] for d, v in points]


def _doc(rows, source, provider, symbol, reason):
    return {"ohlc": rows, "source": source, "provider": provider, "fmp_symbol": symbol, "reason": reason,
            "as_of": datetime.now(timezone.utc).isoformat(timespec="seconds"), "lane": VERSION}


# ---------------------------------------------------------------- lanes
def breadth(s3, bucket, tv_id):
    spec = BREADTH.get(tv_id.upper())
    if not spec:
        return None
    key, scale, label = spec
    doc, _ = _get(s3, bucket, INTERNALS)
    ser = (doc or {}).get("series") or {}
    if key == "ADV-DEC":
        a, d = ser.get("ADVANCERS") or {}, ser.get("DECLINERS") or {}
        pts = sorted((k, float(a[k]) - float(d[k])) for k in a if k in d and a[k] is not None and d[k] is not None)
    else:
        pts = sorted((k, float(v) * scale) for k, v in (ser.get(key) or {}).items() if v is not None)
    if len(pts) < 8:
        return None
    out = _doc(_rows(pts), "JustHodl market internals, computed from every US stock's daily bar (Polygon grouped daily)",
               "JustHodl breadth", "market-internals:" + key,
               label + "; whole-US count by JustHodl's rules, close to but not the exchange's own figure")
    out["name"] = label
    return out


def index_breadth(s3, bucket, tv_id):
    key = _ib_key(tv_id)
    if not key:
        return None
    doc, _ = _get(s3, bucket, key)
    rows = [r for r in (doc or {}).get("ohlc") or [] if isinstance(r, list) and len(r) >= 5 and r[4] is not None]
    if len(rows) < 20:
        return None
    out = _doc([[r[0], r[4], r[4], r[4], r[4], 0] for r in rows], doc.get("source") or "JustHodl index breadth",
               "JustHodl breadth", "index-breadth:" + tv_id.upper(),
               doc.get("reason") or "JustHodl count from today's members; tracks the vendor's figure but is not it")
    out["name"] = doc.get("name") or tv_id
    out["members"] = doc.get("members")
    return out


def econ_calendar(s3, bucket, tv_id):
    t = (tv_id or "").upper()
    if not _EC_ID.match(t):
        return None
    doc, _ = _get(s3, bucket, EC_ROOT + t.replace(":", "__") + ".json")
    obs = [o for o in (doc or {}).get("obs") or [] if isinstance(o, list) and len(o) >= 2 and o[1] is not None]
    if len(obs) < 4:
        return None
    out = _doc([[o[0], o[1], o[1], o[1], o[1], 0] for o in obs], doc.get("source") or "FMP economic calendar (banked by JustHodl)",
               "FMP", "econ-calendar:" + str(doc.get("event") or t), doc.get("why") or "same release in FMP's economic calendar")
    out["name"] = doc.get("name") or t
    return out


def mm_lag(s3, bucket, tv_id):
    spec = MM_LAGS.get((tv_id or "").upper())
    if not spec:
        return None
    n, when = spec
    doc, _ = _get(s3, bucket, INTERNALS)
    pts = sorted((k, float(v)) for k, v in (((doc or {}).get("series") or {}).get("PCT_ABOVE_200DMA") or {}).items() if v is not None)
    if len(pts) < n + 8:
        return None
    lagged = [(pts[i][0], pts[i - n][1]) for i in range(n, len(pts))]
    label = "Percent of US stocks above their 200-day average, %s (JustHodl count)" % when
    out = _doc(_rows(lagged), "JustHodl market internals, computed from every US stock's daily bar (Polygon grouped daily)",
               "JustHodl breadth", "market-internals:PCT_ABOVE_200DMA lag %d" % n,
               "INDEX:MMTH's value %d session%s back on each date; whole-US count by JustHodl's rules" % (n, "" if n == 1 else "s"))
    out["name"] = label
    return out


def _bdays(start, end):
    d = start
    while d <= end:
        if d.weekday() < 5:
            yield d
        d += timedelta(days=1)


def _finra_day(s3, bucket, day):
    """{SYMBOL: [short, exempt, total]} for one trading day; parsed once and kept; None on a closed day."""
    ymd = day.strftime("%Y%m%d")
    key = ROOT + "finra-days/" + ymd + ".json.gz"
    doc, _ = _get(s3, bucket, key)
    if doc is not None:
        return doc.get("rows")
    try:
        st, raw = _http("https://cdn.finra.org/equity/regsho/daily/CNMSshvol%s.txt" % ymd)
    except Exception as e:  # noqa: BLE001
        code = getattr(e, "code", None)
        if code in (403, 404) and day < date.today() - timedelta(days=1):
            _put(s3, bucket, key, {"day": ymd, "rows": None, "closed": True})
        return None
    rows = {}
    for line in raw.decode("utf-8", "replace").splitlines()[1:]:
        p = line.split("|")
        if len(p) < 5 or not p[0].isdigit():
            continue
        try:
            rows[p[1].upper()] = [float(p[2]), float(p[3] or 0), float(p[4])]
        except ValueError:
            continue
    if not rows:
        return None
    _put(s3, bucket, key, {"day": ymd, "rows": rows, "source": "FINRA CNMS daily short volume"})
    return rows


def finra_short(s3, bucket, tv_id, days=260):
    sym = _finra_symbol(tv_id)
    if not sym:
        return None
    key = ROOT + "finra/" + sym + ".json.gz"
    bank, lm = _get(s3, bucket, key)
    if bank and lm and (time.time() - lm.timestamp()) < FRESH_S and len(bank.get("rows") or []) >= 8:
        return bank
    have = {r[0]: r for r in (bank or {}).get("rows") or []}
    end = date.today()
    start = end - timedelta(days=int(days * 1.45))
    if have:
        last = max(have)
        start = max(start, date.fromisoformat(last) + timedelta(days=1))
    want = [d for d in _bdays(start, end) if d.isoformat() not in have]
    if want:
        with ThreadPoolExecutor(max_workers=8) as ex:
            for d, rows in zip(want, ex.map(lambda x: _finra_day(s3, bucket, x), want)):
                if rows and sym in rows:
                    short, _exempt, total = rows[sym]
                    have[d.isoformat()] = [d.isoformat(), short, short, short, short, total]
    out_rows = [have[k] for k in sorted(have)][-1500:]
    if len(out_rows) < 8:
        return None
    out = _doc(out_rows, "FINRA consolidated daily short sale volume (CNMS), public files", "FINRA", "CNMS:" + sym,
               "Short sale volume reported to FINRA for %s across all facilities; volume column is total reported volume" % sym)
    out["name"] = "%s short sale volume (FINRA)" % sym
    try:
        _put(s3, bucket, key, out)
    except Exception:  # noqa: BLE001
        pass
    return out


def _cm_series(asset, metric):
    pts, url = [], CM + "?" + urllib.parse.urlencode({"assets": asset, "metrics": metric, "frequency": "1d",
                                                      "page_size": 10000, "start_time": "2009-01-01"})
    for _ in range(4):
        st, raw = _http(url)
        d = json.loads(raw)
        for row in d.get("data") or []:
            v = row.get(metric)
            if v not in (None, ""):
                pts.append((row["time"][:10], float(v)))
        url = d.get("next_page_url")
        if not url:
            break
    return pts


def coinmetrics(s3, bucket, tv_id):
    parts = _cm_parts(tv_id)
    if not parts:
        return None
    asset, measure = parts
    metrics, transform, label = CM_MEASURE[measure]
    key = ROOT + "coinmetrics/" + tv_id.upper().replace(":", "__") + ".json.gz"
    bank, lm = _get(s3, bucket, key)
    if bank and lm and (time.time() - lm.timestamp()) < FRESH_S:
        return bank if len(bank.get("ohlc") or []) >= 8 else None
    pts, used = [], None
    for m in metrics:
        try:
            pts = _cm_series(asset, m)
        except Exception:  # noqa: BLE001
            pts = []
        if len(pts) >= 8:
            used = m
            break
    if not used:
        if bank and len(bank.get("ohlc") or []) >= 8:
            return bank
        try:
            _put(s3, bucket, key, {"ohlc": [], "empty": True, "as_of": datetime.now(timezone.utc).isoformat()})
        except Exception:  # noqa: BLE001
            pass
        return None
    if transform == "per_second":
        pts = [(d, v / 86400.0) for d, v in pts]
    elif transform == "drawdown":
        hi, out = 0.0, []
        for d, v in pts:
            hi = max(hi, v)
            out.append((d, (v / hi - 1.0) * 100.0 if hi else 0.0))
        pts = out
    name = "%s %s (Coin Metrics)" % (asset.upper(), label)
    out = _doc(_rows(pts), "Coin Metrics community data (free, CC BY-NC 4.0)", "Coin Metrics", "coinmetrics:%s/%s" % (asset, used),
               "Coin Metrics' own measure for the same asset; the original vendor's definition may differ slightly")
    out["name"] = name
    try:
        _put(s3, bucket, key, out)
    except Exception:  # noqa: BLE001
        pass
    return out


def _fred_points(sid, units="lin"):
    """Observations of one FRED series: the API when a key is set (units = FRED's own transform: lin, chg, pch,
    pc1 ...), else FRED's public CSV download (levels only)."""
    key = os.environ.get("FRED_API_KEY") or os.environ.get("FRED_KEY")
    pts = []
    if key:
        q = urllib.parse.urlencode({"series_id": sid, "api_key": key, "file_type": "json", "limit": 100000,
                                    "units": units or "lin"})
        st, raw = _http("https://api.stlouisfed.org/fred/series/observations?" + q, timeout=40)
        for o in json.loads(raw).get("observations") or []:
            try:
                pts.append((o["date"], float(o["value"])))
            except (KeyError, TypeError, ValueError):
                continue
    elif (units or "lin") == "lin":
        st, raw = _http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=" + urllib.parse.quote(sid), timeout=40)
        for line in raw.decode("utf-8", "replace").splitlines()[1:]:
            parts = line.split(",")
            if len(parts) >= 2:
                try:
                    pts.append((parts[0].strip(), float(parts[1])))
                except ValueError:
                    continue
    return pts


def _fred_series(s3, bucket, sid, units):
    key = ROOT + "fred/%s__%s.json.gz" % (sid, units or "lin")
    bank, mod = _get(s3, bucket, key)
    if bank and mod and (datetime.now(timezone.utc) - mod).total_seconds() < FRESH_S:
        return dict(map(tuple, bank.get("points") or []))
    try:
        pts = _fred_points(sid, units)
    except Exception:  # noqa: BLE001
        pts = []
    if len(pts) < 8:
        return dict(map(tuple, (bank or {}).get("points") or []))
    try:
        _put(s3, bucket, key, {"series": sid, "units": units, "points": pts, "lane": VERSION})
    except Exception:  # noqa: BLE001
        pass
    return dict(pts)


def fred_lane(s3, bucket, tv_id):
    """One FRED series as is or with FRED's own transform, or a product of FRED series (a currency cross from
    the Fed's H.10 dollar rates: units of B per unit of A = (B per USD) / (A per USD))."""
    e = _fred_entry(tv_id)
    if not e:
        return None
    parts = []
    for term in e["terms"]:
        sid, ex, units = (list(term) + [1, "lin"])[:3]
        parts.append((_fred_series(s3, bucket, sid, units), float(ex)))
    if not parts or any(not p for p, _ in parts):
        return None
    dates = set(parts[0][0])
    for p, _ in parts[1:]:
        dates &= set(p)
    pts = []
    for d in sorted(dates):
        v, okv = 1.0, True
        for p, ex in parts:
            x = p[d]
            if ex < 0 and x == 0:
                okv = False
                break
            v *= x ** ex
        if okv:
            pts.append((d, round(v, 8)))
    if len(pts) < 8:
        return None
    ids = " x ".join(("%s^%g" % (t[0], t[1]) if len(t) > 1 and float(t[1]) != 1 else t[0]) +
                     ("" if len(t) < 3 or t[2] in ("lin", None) else " (%s)" % t[2]) for t in e["terms"])
    out = _doc(_rows(pts), "FRED (free): " + ids, "FRED", ids, e.get("why") or "FRED series for the same measure")
    out["name"] = e.get("name") or ids
    return out


def _alias_fetch(e, s3=None, bucket=None):
    """[(date, o, h, l, c, vol)] rows for one alias entry, oldest first."""
    k = e["kind"]
    if k == "imf":
        import imf_series                                         # IMF's own SDMX service, strict reviewed packet
        p = imf_series.fetch("imf:" + e["key"], s3, bucket)
        pts = []
        for d, v in p.get("obs") or []:
            if v is not None:
                try:
                    pts.append((str(d)[:10], float(v)))
                except (TypeError, ValueError):
                    continue
        return _rows(sorted(pts))
    if k == "yahoo":
        bars = []
        for rg in ("max", "10y"):                                 # v2.4: Yahoo answers period1=0 with one bar for some
            try:                                                  # exotic symbols (ops 10326); ten years then gives history
                st, raw = _http(PROXY + "/yf-ohlc?" + urllib.parse.urlencode(
                    {"symbol": e["symbol"], "range": rg, "interval": "1d", "nowarehouse": "1"}), timeout=40)
                bars = json.loads(raw).get("bars") or []
            except Exception:                                     # noqa: BLE001
                if rg == "10y":
                    raise
                bars = []
            if len(bars) > 2:
                break
        out = {}
        for b in bars:
            try:
                d = datetime.fromtimestamp(int(b["time"]), timezone.utc).strftime("%Y-%m-%d")
                c = float(b["close"])
                o, h, lo = (float(b[x]) if b.get(x) is not None else c for x in ("open", "high", "low"))
            except (KeyError, TypeError, ValueError):
                continue
            if not (c > 0 or e.get("signed")):
                continue
            v = b.get("value")
            out[d] = [d, o, max(h, o, c), min(lo, o, c), c, float(v) if isinstance(v, (int, float)) else 0]
        return [out[d] for d in sorted(out)]
    if k == "fmp":
        import fmp_lane                                           # Khalid's FMP plan, same index under FMP's code
        return fmp_lane.history(e["symbol"])
    if k == "csi":
        st, raw = _http_h("https://www.csindex.com.cn/csindex-home/perf/index-perf?indexCode=%s&startDate=20050101&endDate=%s"
                          % (e["code"], datetime.now(timezone.utc).strftime("%Y%m%d")), {"Referer": "https://www.csindex.com.cn/"}, 60)
        out = {}
        for b in json.loads(raw).get("data") or []:
            try:
                td = str(b["tradeDate"])
                d = "%s-%s-%s" % (td[:4], td[4:6], td[6:8])
                c = float(b["close"])
                o = float(b.get("open") or c)
                h = float(b.get("high") or c)
                lo = float(b.get("low") or c)
            except (KeyError, TypeError, ValueError):
                continue
            if c > 0:
                v = b.get("tradingVol")
                out[d] = [d, o, max(h, o, c), min(lo, o, c), c, float(v) if isinstance(v, (int, float)) else 0]
        return [out[d] for d in sorted(out)]
    if k == "cni":                                                # Shenzhen's index company publishes its 399xxx closes
        st, raw = _http("http://hq.cnindex.com.cn/market/market/getIndexDailyDataWithDataFormat?" + urllib.parse.urlencode(
            {"indexCode": e["code"], "startDate": "1990-01-01", "frequency": "day",
             "endDate": datetime.now(timezone.utc).strftime("%Y-%m-%d")}), timeout=60)
        data = json.loads(raw).get("data") or {}
        cols = [str(c) for c in (data.get("items") or [])]
        ix = {c: cols.index(c) for c in ("timestamp", "open", "high", "low", "close", "volume") if c in cols}
        out = {}
        for it in data.get("data") or []:
            try:
                d = it[ix.get("timestamp", 0)]
                if isinstance(d, (int, float)):                   # epoch ms; read on Beijing time so the session day holds
                    d = datetime.fromtimestamp(d / 1000 + 8 * 3600, timezone.utc).strftime("%Y-%m-%d")
                d = str(d)[:10]
                if re.match(r"^\d{8}$", d):
                    d = "%s-%s-%s" % (d[:4], d[4:6], d[6:8])
                c = float(it[ix.get("close", 5)])
                o = float(it[ix["open"]]) if "open" in ix and it[ix["open"]] is not None else c
                h = float(it[ix["high"]]) if "high" in ix and it[ix["high"]] is not None else c
                lo = float(it[ix["low"]]) if "low" in ix and it[ix["low"]] is not None else c
            except (IndexError, KeyError, TypeError, ValueError):
                continue
            if c > 0 and re.match(r"^\d{4}-\d{2}-\d{2}$", d):
                out[d] = [d, o, max(h, o, c), min(lo, o, c), c, 0]
        return [out[d] for d in sorted(out)]
    if k == "stoxx":
        st, raw = _http("https://www.stoxx.com/document/Indices/Current/HistoricalData/h_%s.txt" % e["code"].lower(), timeout=60)
        pts = {}
        pat = re.compile(r"^(\d{2})\.(\d{2})\.(\d{4});%s;(-?[0-9.]+)\s*$" % re.escape(e["code"]), re.I)
        for line in raw.decode("utf-8", "replace").splitlines():
            m = pat.match(line.strip())
            if m and float(m.group(4)) > 0:
                pts["%s-%s-%s" % (m.group(3), m.group(2), m.group(1))] = float(m.group(4))
        return _rows(sorted(pts.items()))
    if k == "cboe_vx":
        return _cboe_vx_front()
    if k == "nasdaqgiw":                                          # v2.14.0: Nasdaq Global Index Watch, the index's own daily values
        return _rows_ohlc(_giw_points(e["id"]))
    if k == "euronext":                                           # v2.14.1: Euronext's own daily history file for one index or listing
        return _rows_ohlc(_euronext_points(e["isin"], e["mic"]))
    if k == "okx":                                                # v2.14.4: OKX's own public daily candles for one pair
        return _okx_rows(e["inst"])
    if k == "cboeq":
        st, raw = _http("https://cdn-api.cboe.com/api/global/delayed_quotes/charts/historical/_%s.json" % e["symbol"], timeout=55)
        j = json.loads(raw)
        if not isinstance(j, dict) or j.get("symbol") != "_" + e["symbol"]:
            return []
        pts = {}
        for row in j.get("data") or []:
            try:
                c = float(row.get("close"))
            except (TypeError, ValueError, AttributeError):
                continue
            if re.match(r"^\d{4}-\d{2}-\d{2}$", str(row.get("date") or "")) and c == c:
                pts[row["date"]] = c
        return _rows(sorted(pts.items()))
    if k in ("route", "imfsdmx", "dbnomics", "ilo", "oecdsdmx", "bissdmx"):
        return _rows(_transform(_scaled(_kind2_points(e), e.get("scale")), e.get("transform")))
    pts = []
    if k == "boc":
        st, raw = _http("https://www.bankofcanada.ca/valet/observations/%s/json?start_date=2000-01-01" % e["series"], timeout=60)
        for o in json.loads(raw).get("observations") or []:
            v = (o.get(e["series"]) or {}).get("v")
            if v not in (None, ""):
                pts.append((o["d"], float(v)))
    elif k == "rba":
        import csv
        import io
        st, raw = _http("https://www.rba.gov.au/statistics/tables/csv/f2-data.csv", timeout=60)
        lines = list(csv.reader(io.StringIO(raw.decode("utf-8-sig", "replace"))))
        sid = next((l for l in lines if l and l[0] == "Series ID"), [])
        if e["series"] in sid:
            c = sid.index(e["series"])
            for l in lines:
                if len(l) > c and re.match(r"\d{2}-[A-Za-z]{3}-\d{4}$", l[0] or "") and l[c].strip():
                    pts.append((datetime.strptime(l[0], "%d-%b-%Y").strftime("%Y-%m-%d"), float(l[c])))
    elif k == "mof":
        import csv
        import io
        seen = {}
        for url in ("https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/historical/jgbcme_all.csv",
                    "https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/jgbcme.csv"):
            st, raw = _http(url, timeout=90)
            lines = list(csv.reader(io.StringIO(raw.decode("latin-1", "replace"))))
            hdr = next((l for l in lines if l and l[0] == "Date"), None)
            if not hdr or e["series"] not in hdr:
                continue
            c = hdr.index(e["series"])
            for l in lines:
                if l and re.match(r"\d{4}/\d{1,2}/\d{1,2}$", l[0]) and len(l) > c and l[c].strip() not in ("", "-"):
                    y, m, d = l[0].split("/")
                    seen["%s-%02d-%02d" % (y, int(m), int(d))] = float(l[c])
        pts = list(seen.items())
    elif k == "shiller":
        pts = _shiller_points(e)
    elif k == "weo":
        flow, through = e["flow"], str(e.get("through") or "")
        if flow == "latest":                                      # v2.4: follow each new WEO; reported years = vintage year - 1
            flow = _weo_latest()
            if through in ("", "auto"):
                through = str(int(flow.split(",")[1][4:8]) - 1)
        st, raw = _http("https://api.imf.org/external/sdmx/2.1/data/%s/%s.%s.A" % (flow, e["iso3"], e["ind"]), timeout=60)
        ys = {}
        for m in re.finditer(rb'TIME_PERIOD="(\d{4})[^"]*"[^>]*?OBS_VALUE="([-0-9.Ee+]+)"', raw):
            ys[m.group(1).decode()] = float(m.group(2))
        if not ys:
            for m in re.finditer(rb'OBS_VALUE="([-0-9.Ee+]+)"[^>]*?TIME_PERIOD="(\d{4})', raw):
                ys[m.group(2).decode()] = float(m.group(1))
        for y, x in ys.items():
            if not through or y <= through:                       # the WEO carries forecasts; keep reported years
                pts.append(("%s-01-01" % y, x))
    elif k == "worldbank":
        st, raw = _http("https://api.worldbank.org/v2/country/%s/indicator/%s?format=json&per_page=20000"
                        % (e["iso3"], e["ind"]), timeout=40)
        j = json.loads(raw)
        for row in (j[1] if isinstance(j, list) and len(j) > 1 and j[1] else []):
            if row.get("value") is not None and str(row.get("date", "")).isdigit():
                pts.append(("%s-01-01" % row["date"], float(row["value"])))
    elif k == "imfdm":
        st, raw = _http("https://www.imf.org/external/datamapper/api/v1/%s/%s" % (e["ind"], e["iso3"]), timeout=40)
        ys = ((json.loads(raw).get("values") or {}).get(e["ind"]) or {}).get(e["iso3"]) or {}
        through = str(e.get("through") or "")
        for y, x in ys.items():
            if x is not None and str(y).isdigit() and (not through or y <= through):   # DataMapper carries forecasts
                pts.append(("%s-01-01" % y, float(x)))
    return _rows(sorted(pts))


_WEO = {"t": 0.0, "flow": None}


def _weo_latest():
    """Newest IMF.RES WEO_YYYY_(APR|OCT)_VINTAGE flow on api.imf.org (cached 6 h per container)."""
    if _WEO["flow"] and time.time() - _WEO["t"] < 6 * 3600:
        return _WEO["flow"]
    st, raw = _http("https://api.imf.org/external/sdmx/2.1/dataflow", timeout=60)
    vs = sorted(set(re.findall(rb"WEO_(20\d\d)_(APR|OCT)_VINTAGE", raw)), key=lambda v: (v[0], v[1] == b"OCT"))
    if not vs:
        raise ValueError("no WEO vintage listed")
    _WEO.update({"t": time.time(), "flow": "IMF.RES,WEO_%s_%s_VINTAGE,1.0.0" % (vs[-1][0].decode(), vs[-1][1].decode())})
    return _WEO["flow"]


def _period(p):
    """SDMX / DBnomics period -> YYYY-MM-DD (2026-M03, 2026M03, 2026-03, 2026-Q1, 2026Q1, 2026, 2026-03-31)."""
    p = str(p or "").strip()
    m = re.match(r"^(\d{4})-?M(\d{1,2})$", p) or re.match(r"^(\d{4})-(\d{2})$", p)
    if m:
        return "%s-%02d-01" % (m.group(1), int(m.group(2)))
    m = re.match(r"^(\d{4})-?Q([1-4])$", p)
    if m:
        return "%s-%02d-01" % (m.group(1), int(m.group(2)) * 3 - 2)
    if re.match(r"^\d{4}$", p):
        return p + "-01-01"
    return p[:10] if re.match(r"^\d{4}-\d{2}-\d{2}", p) else ""


def _scaled(pts, scale):
    """Multiply every value by the entry's reviewed unit factor (thousands of persons -> persons, mb/d -> b/d)."""
    if not scale or scale == 1:
        return pts
    return [(d, v * scale) for d, v in pts]


def _kind2_points(e):
    """[(date, value)] oldest first for kinds route / imfsdmx / dbnomics (level, before any transform)."""
    k, pts = e["kind"], {}
    if k == "route":
        st, raw = _http(PROXY + "/series?id=" + urllib.parse.quote(e["target"], safe=""), timeout=60)
        j = json.loads(raw)
        for r in j.get("ohlc") or []:
            try:
                pts[str(r[0])[:10]] = float(r[4])
            except (IndexError, TypeError, ValueError):
                continue
        if not pts:                                               # v2.8.2: FRED / Eurostat / ECB answer observations
            for o in j.get("obs") or []:                          # [date, value], not bars (ops 10370)
                try:
                    pts[str(o[0])[:10]] = float(o[1])
                except (IndexError, TypeError, ValueError):
                    continue
    elif k == "imfsdmx":
        st, raw = _http_h("https://api.imf.org/external/sdmx/2.1/data/IMF.STA,%s,%s/%s?startPeriod=1990"
                          % (e["flow"], e["ver"], e["key"]), {"Accept": "application/vnd.sdmx.structurespecificdata+xml;version=2.1"}, 60)
        for m in re.finditer(rb"<Obs\b[^>]*>", raw):
            t = re.search(rb'TIME_PERIOD="([^"]+)"', m.group(0))
            v = re.search(rb'OBS_VALUE="([-0-9.Ee+]+)"', m.group(0))
            if t and v:
                d = _period(t.group(1).decode())
                if d:
                    pts[d] = float(v.group(1))
    elif k in ("oecdsdmx", "bissdmx"):
        import csv
        url = ("https://sdmx.oecd.org/public/rest/data/%s/%s?startPeriod=1990&dimensionAtObservation=AllDimensions"
               % (e["flow"], e["key"])) if k == "oecdsdmx" else \
              ("https://stats.bis.org/api/v2/data/dataflow/BIS/%s/%s/%s?startPeriod=1990&format=csv"
               % (e["flow"], e.get("ver") or "1.0", e["key"]))          # v1 answers XML whatever is asked (ops 10372)
        st, raw = _http_h(url, {"Accept": "application/vnd.sdmx.data+csv; charset=utf-8"} if k == "oecdsdmx" else {}, 60)
        for row in csv.DictReader(io.StringIO(raw.decode("utf-8-sig", "replace"))):
            d = _period(row.get("TIME_PERIOD") or "")
            try:
                v = float(row.get("OBS_VALUE") or "")
            except ValueError:
                continue
            if d:
                pts[d] = v
    elif k == "dbnomics":
        st, raw = _http("https://api.db.nomics.world/v22/series/%s/%s/%s?observations=1&format=json"
                        % (e["provider"], urllib.parse.quote(e["dataset"], safe=".-_@"),
                           urllib.parse.quote(e["series"], safe=".-_:")), timeout=60)
        docs = ((json.loads(raw).get("series") or {}).get("docs") or [])
        if docs:
            for p, v in zip(docs[0].get("period") or [], docs[0].get("value") or []):
                d = _period(p)
                if d and isinstance(v, (int, float)):
                    pts[d] = float(v)
    elif k == "ilo":
        import csv
        st, raw = _http("https://rplumber.ilo.org/data/indicator/?" + urllib.parse.urlencode(
            {"id": e["indicator"], "ref_area": e["ref_area"], "sex": e.get("sex") or "SEX_T",
             "classif1": e.get("classif1") or "AGE_YTHADULT_YGE15", "timefrom": "1990", "type": "code", "format": ".csv"}),
            timeout=60)
        for row in csv.DictReader(io.StringIO(raw.decode("utf-8-sig", "replace"))):
            if (row.get("ref_area") or e["ref_area"]) != e["ref_area"]:
                continue
            d = _period(row.get("time") or "")
            try:
                v = float(row.get("obs_value") or "")
            except ValueError:
                continue
            if d:
                pts[d] = v
    return sorted(pts.items())


def _transform(pts, how):
    """Percent change the way TradingView prints it: yoy against the observation one year earlier, qoq against the one
    three months earlier (the same day for monthly / quarterly data, else the last one at most 10 days before that
    day), mom against the previous observation."""
    if not how or not pts:
        return pts
    if how == "chg":                                  # v2.10: change on the previous observation, in the series' units
        return [(pts[i][0], round(pts[i][1] - pts[i - 1][1], 6)) for i in range(1, len(pts))]   # (EIA weekly stock changes)
    import bisect
    ds = [d for d, _ in pts]
    out = []
    for i, (d, v) in enumerate(pts):
        base = None
        if how == "mom":
            base = pts[i - 1][1] if i else None
        else:
            y, m = int(d[:4]), int(d[5:7]) - (12 if how == "yoy" else 3)
            while m < 1:
                y, m = y - 1, m + 12
            try:
                ref = date(y, m, min(int(d[8:10]), 28 if m == 2 else 30 if m in (4, 6, 9, 11) else 31))
            except ValueError:
                continue
            j = bisect.bisect_right(ds, ref.isoformat()) - 1
            if j >= 0 and (ref - date.fromisoformat(ds[j])).days <= 10:
                base = pts[j][1]
        if base not in (None, 0):
            out.append((d, round((v / base - 1) * 100, 6)))
    return out


CBOE_VX_LIST = "https://www.cboe.com/us/futures/market_statistics/historical_data/product/list/VX/"
CBOE_CDN = "https://cdn.cboe.com/"
_CBOE_PATH = re.compile(r"^data/us/futures/market_statistics/historical_data/VX/VX_\d{4}-\d{2}-\d{2}\.csv$")


def _cboe_vx_contracts(raw):
    """Monthly VX contracts [(expiry, path)] from Cboe's product list, oldest first (weeklies left out)."""
    out = {}
    for _, rows in (json.loads(raw) or {}).items():
        for r in rows or []:
            if not isinstance(r, dict) or r.get("futures_root") != "VX" or r.get("duration_type") != "M":
                continue
            exp, path = str(r.get("expire_date") or "")[:10], str(r.get("path") or "")
            if re.match(r"^\d{4}-\d{2}-\d{2}$", exp) and _CBOE_PATH.match(path):
                out[exp] = path
    return sorted(out.items())


def _cboe_vx_rows(raw):
    """{date: [o, h, l, settle, volume]} from one Cboe VX contract file; settle is the close (Close is 0 on quiet days)."""
    import csv
    import io
    out = {}
    for r in csv.DictReader(io.StringIO(raw.decode("utf-8-sig", "replace"))):
        try:
            d = str(r.get("Trade Date") or "").strip()[:10]
            c = float(r.get("Settle") or 0)
        except (TypeError, ValueError):
            continue
        if not re.match(r"^\d{4}-\d{2}-\d{2}$", d) or c <= 0:
            continue
        def f(x):
            try:
                v = float(r.get(x) or 0)
            except (TypeError, ValueError):
                v = 0.0
            return v if v > 0 else c
        try:
            vol = float(r.get("Total Volume") or 0)
        except (TypeError, ValueError):
            vol = 0.0
        o, h, lo = f("Open"), f("High"), f("Low")
        out[d] = [o, max(h, o, c), min(lo, o, c), c, vol]
    return out


def _cboe_vx_front(months=40, today=None):
    """VIX futures front month: each trade date takes the monthly contract with the nearest expiry AFTER that date
    (rolls the day after expiry, so the expiry-day settlement on the special opening quote is never spliced in)."""
    st, raw = _http(CBOE_VX_LIST, timeout=40)
    cons = _cboe_vx_contracts(raw)
    today = today or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    past = [c for c in cons if c[0] <= today]
    first = len(past) - months if len(past) >= months else 0
    use = cons[first:first + months + 3]
    floor = cons[first - 1][0] if first > 0 else ""                # days before the earlier expiry belong to an unread contract
    from concurrent.futures import ThreadPoolExecutor

    def get(c):
        try:
            return c[0], _cboe_vx_rows(_http(CBOE_CDN + c[1], timeout=30)[1])
        except Exception:  # noqa: BLE001
            return c[0], {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        books = dict(ex.map(get, use))
    exps = [c[0] for c in use]
    days = sorted({d for b in books.values() for d in b if d > floor})
    rows = []
    for d in days:
        exp = next((x for x in exps if x > d), None)
        r = (books.get(exp) or {}).get(d) if exp else None
        if r:
            rows.append([d] + r)
    return rows


WHOLE_HISTORY_KINDS = ("nasdaqgiw", "euronext", "okx")     # v2.14.4: kinds that read the publisher's or exchange's whole daily history


def library_row(tv_id):
    """True when the reviewed map reads this id from JustHodl's own library, or from a publisher's own whole daily history (Nasdaq
    Global Index Watch, Euronext, OKX): either way the whole history comes on every read, so it goes before a saved answer
    of an earlier opening (a row that stood on Yahoo's one-day reading kept that one day)."""
    e = _alias_entry(tv_id)
    return bool(e and ((e.get("kind") == "route" and str(e.get("target") or "").startswith("lib:")) or e.get("kind") in WHOLE_HISTORY_KINDS))


def alias_lane(s3, bucket, tv_id):
    e = _alias_entry(tv_id)
    if not e:
        return None
    key = ROOT + "alias/" + re.sub(r"[^A-Za-z0-9_.\-!]", "__", tv_id.upper()) + ".json.gz"
    bank, mod = _get(s3, bucket, key)
    said = lambda x: {k: v for k, v in (x or {}).items() if k not in ("name", "why")}
    if bank and bank.get("entry") and said(bank["entry"]) != said(e):  # v2.13.4: the id was pointed at another series since
        bank = None
    rows = None
    if bank and mod and (datetime.now(timezone.utc) - mod).total_seconds() < FRESH_S:
        rows = bank.get("ohlc")
    accum = e.get("kind") == "yahoo" and e.get("accum") is True   # v2.7: Yahoo gives only today's value
    if not rows:
        try:
            rows = _alias_fetch(e, s3, bucket)
        except Exception:  # noqa: BLE001
            rows = []
        if accum:                                                 # keep every day's value: the history grows a day a time
            old = (bank or {}).get("ohlc") or []
            merged = {str(r[0])[:10]: list(r) for r in old}
            for r in rows:
                merged[str(r[0])[:10]] = list(r)
            rows = [merged[k] for k in sorted(merged)]
            if rows:
                try:
                    _put(s3, bucket, key, {"tv_symbol": tv_id.upper(), "entry": e, "ohlc": rows, "lane": VERSION})
                except Exception:  # noqa: BLE001
                    pass
        elif len(rows) >= 8:
            try:
                _put(s3, bucket, key, {"tv_symbol": tv_id.upper(), "entry": e, "ohlc": rows, "lane": VERSION})
            except Exception:  # noqa: BLE001
                pass
        else:
            rows = (bank or {}).get("ohlc") or []                # the source failed: an older bank still answers
    if len(rows) < (1 if accum else 8):
        return None
    label = {"yahoo": ("Yahoo's daily value (%s) through JustHodl's data proxy, kept day by day since %s (Yahoo gives no older "
                       "history)" % (e.get("symbol"), str(rows[0][0])[:10])) if accum else
             "Yahoo daily history (%s) through JustHodl's data proxy" % e.get("symbol"),
             "fmp": "FMP daily history (%s)" % e.get("symbol"),
             "worldbank": "World Bank %s, %s" % (e.get("ind"), e.get("iso3")),
             "imfdm": "IMF DataMapper %s, %s" % (e.get("ind"), e.get("iso3")),
             "imf": "IMF %s" % e.get("key"),
             "csi": "China Securities Index Co. daily closes, index %s" % e.get("code"),
             "cni": "CNI (Shenzhen Securities Information) daily closes, index %s" % e.get("code"),
             "stoxx": "STOXX daily history file, index %s" % e.get("code"),
             "cboe_vx": "Cboe VIX futures daily settlements, front monthly contract",
             "cboeq": "Cboe's own daily history of %s" % e.get("symbol"),
             "boc": OFFICIAL_YIELDS["boc"].get(e.get("series"), ""),
             "rba": OFFICIAL_YIELDS["rba"].get(e.get("series"), ""),
             "mof": OFFICIAL_YIELDS["mof"].get(e.get("series"), ""),
             "route": "%s through JustHodl's series service" % e.get("target"),
             "imfsdmx": "IMF %s %s" % (e.get("flow"), e.get("key")),
             "dbnomics": "DBnomics %s/%s/%s" % (e.get("provider"), e.get("dataset"), e.get("series")),
             "ilo": "ILO %s, %s" % (e.get("indicator"), e.get("ref_area")),
             "oecdsdmx": "OECD %s %s" % (str(e.get("flow", "")).split(",")[1].split("@")[-1] if "," in str(e.get("flow", "")) else e.get("flow"), e.get("key")),
             "bissdmx": "BIS %s %s" % (e.get("flow"), e.get("key")),
             "shiller": "Robert Shiller's monthly S&P 500 data (Yale), %s%s" % (SHILLER_FIELDS.get(e.get("field"), ""), {"Q": ", quarter ends", "Y": ", once a year"}.get(e.get("freq"), ", monthly")),
             "nasdaqgiw": "Nasdaq Global Index Watch, the index's own daily values (%s, personal use)" % e.get("id"),
             "euronext": "Euronext's own daily history file (%s on %s, personal use)" % (e.get("isin"), e.get("mic")),
             "okx": "OKX's own public daily candles, %s (UTC days)" % e.get("inst"),
             "weo": "IMF World Economic Outlook %s, %s, %s" % ("newest edition" if e.get("flow") == "latest" else (str(e.get("flow", "")) + ",,").split(",")[1].replace("_VINTAGE", "").replace("WEO_", ""), e.get("ind"), e.get("iso3"))}[e["kind"]]
    if e.get("scale") and e.get("scale") != 1:
        label += (", troy ounces in tonnes" if e["scale"] in (3.11034768e-05, 31.1034768) else
                  ", gold at the IMF's SDR 35 an ounce, in tonnes" if e["scale"] == 8.886707657142857e-07 else
                  ", x%s to match the usual units" % ("{:,}".format(e["scale"]) if e["scale"] >= 1 else e["scale"]))
    if e.get("transform"):
        label += {"yoy": ", % change on a year", "mom": ", % change on the previous period", "qoq": ", % change on 3 months", "chg": ", change on the previous period"}[e["transform"]]
    symbol = e.get("symbol") or e.get("target") or e.get("key") or e.get("code") or e.get("series") or e.get("indicator") or e.get("id") or e.get("isin") or e.get("inst") or \
        ("VX front month" if e["kind"] == "cboe_vx" else "S&P 500 " + str(e.get("field")) if e["kind"] == "shiller" else "%s:%s" % (e.get("ind"), e.get("iso3")))
    out = _doc(rows, label + ("" if e["kind"] == "fmp" else " (free)"),
               {"yahoo": "Yahoo", "fmp": "FMP", "worldbank": "World Bank", "imfdm": "IMF", "imf": "IMF", "csi": "CSI", "cni": "CNI", "stoxx": "STOXX", "cboe_vx": "Cboe", "cboeq": "Cboe",
                "boc": "Bank of Canada", "rba": "RBA", "mof": "Japan MOF", "weo": "IMF",
                "route": (str(e.get("target", "")).split(":", 1)[-1].split("/")[0] if str(e.get("target", "")).startswith("lib:") else str(e.get("target", "")).split(":")[0]).upper(), "imfsdmx": "IMF", "oecdsdmx": "OECD", "bissdmx": "BIS", "dbnomics": "DBnomics", "ilo": "ILO", "shiller": "Shiller (Yale)", "nasdaqgiw": "Nasdaq", "euronext": "Euronext", "okx": "OKX"}[e["kind"]],
               symbol, e.get("why") or "same series under the free source's own code; latest value equal to TradingView's")
    out["name"] = e.get("name") or symbol
    return out


_DIRECT_FMP = re.compile(r"^(\^[A-Z0-9.]{2,12}|[0-9A-Z]{3,10}\.(MI|IS|JO|SZ|SS|AX|TO|PA|AS|MC|L|DE|HK|T|KS|NS|BO|SA|MX|SW))$")


def direct_lane(s3, bucket, ysym):
    """Yahoo-style id (^RUI, CL=F, EURUSD=X, BTC-USD, FTSEMIB.MI) straight from FMP or the data proxy's Yahoo feed,
    banked like an alias.  Used when the TradingView bar fetcher is busy or has no bank, so an index or a future
    still answers with the SAME instrument: FMP first for index codes and listed suffixes, Yahoo for the rest."""
    y = (ysym or "").strip().upper()
    if not _YAHOO_SYM.match(y):
        return None
    key = ROOT + "direct/" + re.sub(r"[^A-Za-z0-9_.\-!=^]", "__", y) + ".json.gz"
    bank, mod = _get(s3, bucket, key)
    if bank and mod and (datetime.now(timezone.utc) - mod).total_seconds() < FRESH_S and len(bank.get("ohlc") or []) >= 8:
        rows, kind = bank["ohlc"], bank.get("kind") or "yahoo"
    else:
        order = ["fmp", "yahoo"] if _DIRECT_FMP.match(y) else ["yahoo"]
        rows, kind = [], None
        for k in order:
            try:
                got = _alias_fetch({"kind": k, "symbol": y}, s3, bucket)
            except Exception:  # noqa: BLE001
                got = []
            if len(got) < 8 or (kind and str(got[-1][0])[:10] <= str(rows[-1][0])[:10]):
                continue
            rows, kind = got, k
            # FMP's copy of an index can stop (^MERV at Oct 16): an old last bar lets Yahoo try for a newer one
            try:
                if (datetime.now(timezone.utc).date() - date.fromisoformat(str(rows[-1][0])[:10])).days <= 7:
                    break
            except ValueError:
                break
        if kind:
            try:
                _put(s3, bucket, key, {"symbol": y, "kind": kind, "ohlc": rows, "lane": VERSION})
            except Exception:  # noqa: BLE001
                pass
        else:
            rows = (bank or {}).get("ohlc") or []
            kind = (bank or {}).get("kind") or "yahoo"
    if len(rows) < 8:
        return None
    label = "FMP daily history (%s)" % y if kind == "fmp" else "Yahoo daily history (%s) through JustHodl's data proxy (free)" % y
    out = _doc(rows, label, "FMP" if kind == "fmp" else "Yahoo", y, "same instrument under the source's own code")
    out["name"] = y
    return out


def bars(s3, bucket, tv_id):
    t = (tv_id or "").upper()
    if t in BREADTH:
        if _ib_key(t) and _ib_known(t):          # whole-US file from the exchange breadth engine: longer, same rules
            ib = index_breadth(s3, bucket, t)     # as the NYSE / Nasdaq / NYSE American counts beside it
            if ib:
                return ib
        return breadth(s3, bucket, t)
    if t in MM_LAGS:
        return mm_lag(s3, bucket, t)
    if t in IB_ALIAS:
        return ib_alias(s3, bucket, t)
    if _ec_known(t):
        ec = econ_calendar(s3, bucket, t)
        if ec:
            return ec
    if _ib_key(t) and ((t.startswith("INDEX:") and _IB_ID.match(t)) or _ib_known(t)):
        ib = index_breadth(s3, bucket, t)
        if ib:
            return ib
    if t in CMC_IDS:
        return cmc_global(s3, bucket, t)
    if t in COIN_SHARE:
        return coin_share(s3, bucket, t)
    if _finra_symbol(t):
        return finra_short(s3, bucket, t)
    if _cm_parts(t):
        return coinmetrics(s3, bucket, t)
    if _fred_entry(t):
        return fred_lane(s3, bucket, t)
    if _alias_entry(t):
        return alias_lane(s3, bucket, t)
    return None
