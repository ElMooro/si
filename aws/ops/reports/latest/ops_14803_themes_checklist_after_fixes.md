# ops 14803 - corrected theme heat, pick models, buy checklist, sell signals, then tool verdicts and best trades, and the engines that ran out of time

**Status:** success  
**Duration:** 1057.7s  
**Finished:** 2026-12-22T02:40:57+00:00  

## Log
- `02:29:30` ✅ stage 1 justhodl-theme-heat: data/theme-heat.json written after 370s
- `02:29:30` ✅ stage 1 justhodl-pick-models: data/pick-models.json written after 128s
- `02:29:30` ✅ stage 1 justhodl-sell-rules: data/sell-signals.json written after 79s
- `02:29:30` ✅ stage 1 justhodl-top-signals: data/top-signals.json written after 127s
- `02:29:30` ✅ stage 1 justhodl-bottom-signals: data/bottom-signals.json written after 127s
- `02:29:30` ✅ stage 1 justhodl-blackswan-watch: data/blackswan-watch.json written after 115s
- `02:29:30` ✅ stage 1 justhodl-opportunity-screener: screener/opportunity-screener.json written after 6s
- `02:29:30` ✅ stage 1 justhodl-portfolio-builder: data/portfolio-builder.json written after 139s
- `02:40:36` ✅ stage 2 justhodl-buy-check: data/buy-check/screener.json written after 665s
- `02:40:43` ✅ stage 3 justhodl-tool-verdicts: data/tool-verdicts.json written after 6s
- `02:40:56` ✅ stage 4 justhodl-best-trades: data/best-trades.json written after 12s
- `02:40:56` themes: [('Cybersecurity', 96.4, 'hot'), ('Shipping', 87.7, 'hot'), ('Biotech and genomics', 86.4, 'hot'), ('Medical devices', 83.7, 'hot, cooling'), ('Water', 81.2, 'hot'), ('Retail and consumer', 78.3, 'hot'), ('Pharma and weight-loss drugs', 77.9, 'hot'), ('Video games and esports', 77.4, 'hot, cooling'), ('Consumer staples sector', 76.7, 'hot, still heating'), ('Software and cloud', 75.1, 'hot, still heating'), ('Health care sector', 72.0, 'cooling'), ('India', 71.4, 'warm')]
- `02:40:56` theme coverage: {'symbols': 818, 'of': 833, 'from_bank': [], 'missing': ['AES', 'ANT', 'AY', 'AZRE', 'BITF', 'CMA', 'EA', 'FI', 'GLASF', 'IRDM', 'LTHM', 'NERD', 'PCRFY', 'ROKU', 'TRSSF'], 'fund_files': 126, 'wiki_articles': 78, 'corporate_actions': {'CTVA': '2026-10-01', 'XNDU': '2026-05-04'}, 'behind': {'FGXXX': '2026-12-22'}, 'notes': {'AES': '1 bars', 'ANT': '22 bars', 'AY': '0 bars', 'AZRE': '0 bars', 'BITF': '0 bars', 'CMA': '0 bars', 'EA': '1 bars', 'FI': '0 bars', 'GLASF': '0 bars', 'IRDM': '1 bars', 'LTHM': '0 bars', 'NERD': '1 bars', 'PCRFY': '0 bars', 'ROKU': '1 bars', 'TRSSF': '0 bars', 'wiki:Commercial_spaceflight': 'kept', 'wiki:Computer_security': 'kept', 'wiki:Container_ship': 'kept', 'wiki:Electricity_generation': 'kept', 'wiki:Esports': 'kept', 'wiki:Fertilizer': 'kept', 'wiki:Industrial_robot': 'kept', 'wiki:Infrastructure': 'kept', 'wiki:Internet_in_China': 'kept', 'wiki:Lithium': 'kept', 'wiki:Photovoltaics': 'kept', 'wiki:Price_of_oil': 'kept', 'wiki:Quantum_computing': 'kept', 'wiki:Silver': 'kept', 'wiki:Small_modular_reactor': 'kept', 'wiki:Social_media': 'kept', 'wiki:Software_as_a_service': 'kept', 'wiki:Wind_power': 'kept'}}
- `02:40:56` rule spx True: ascending on 3-month bars (3-month ascending, monthly ascending)
- `02:40:56` rule dxy False: ascending on monthly bars (3-month sideways, monthly ascending)
- `02:40:56` rule credit False: yield to worst 8.62% (+0.96 pts in 3 months); spread 3.65% (+0.97 in 3 months, +0.18 in a month)
- `02:40:56` rule junk True: ICE BofA high yield total return +0.5% in 4 weeks, -1.6% in 13 weeks; HYG -3.2% in 13 weeks, JNK -3.1% in 13 weeks
- `02:40:56` rule angel False: ANGL -0.6% in 4 weeks, -5.6% in 13 weeks; FALN -5.8% in 13 weeks
- `02:40:56` rule rates False: 10-year 4.98% (-0.03 pts in 3 months, -0.09 in a month, 6-month average 4.86%); auctions 10y calm (bid-to-cover 2.64 vs 2.53 usual), 30y calm (bid-to-cover 2.57 vs 2.44 usual)
- `02:40:56` rule fed True: total assets +3bn, net liquidity +31bn, securities held outright +8bn in 13 weeks
- `02:40:56` rule repo True: SOFR 4.18% vs top of the Fed's range 4.25% (highest in a month 4.20%)
- `02:40:56` rule fails True: Treasury fails $196bn a week over the last 4 weeks vs $200bn usual in the year before (1.0x; week of 2026-12-09)
- `02:40:56` rule infl False: CPI 3.7% over a year, core 2.9% (month of 2026-11)
- `02:40:56` rule ciss True: US 0.02 vs 0.19 line (+0.00 in 3 months); euro area 0.02 vs 0.17 line (-0.02 in 3 months); euro area sovereign 0.04 vs 0.09 line (+0.01 in 3 months); Japan: Nikkei -13% from its 3-month high, yen +1.5% in a month
- `02:40:56` rule world False: emerging -7.5% in 13 weeks, 24% over 40-week avg; frontier -9.6% in 13 weeks, 0% over 40-week avg; Spain -1.9%; France +1.9%; Netherlands +2.3%; Finland -6.0% (under 40-week avg)
- `02:40:56` rule lei True: OECD leading indicator 100.96 (+0.03 on the month, +0.14 in 3 months; month of 2026-10)
- `02:40:56` rule cycle True: real GDP +4.3% annualized on the quarter, +2.3% on a year (quarter of 2026-07); Sahm rule -0.03 (recession signal at 0.50); global business cycle engine: global recovery
- `02:40:56` rule mfg True: industrial production +0.5%, manufacturing +0.7% in 6 months (month of 2026-11)
- `02:40:56` rule jobs True: US 4.0% (-7% on a year); California 5.0% (-8% on a year); Las Vegas 4.9% (-16% on a year); Black men 5.5% (-21% on a year)
- `02:40:56` rule crisis True: Chicago Fed conditions -0.43; VIX 17.4; St. Louis stress -0.22; crisis score 83 (alarm 85); canary war room calm
- `02:40:56` screener: {'screened': 4991, 'stocks': 3285, 'etfs': 1675, 'assets': 31, 'fits': 2, 'top': ['IHS', 'DHC'], 'near': ['CZR', 'ZIM', 'CURB', 'PRCT', 'RPD', 'COLL', 'OBIO', 'CRMD', 'PYXS'], 'status': {'read': 4960, 'short': 269}, 'seconds': 598.5}
- `02:40:56` lean buy 1486, funds and markets among them: ['ARK Genomic Revolution ETF', 'ARK Innovation ETF', 'United States Natural Gas Fund LP']
- `02:40:56` notes: []
- `02:40:56` best trades: {'as_of': '2026-12-21', 'picks': [{'t': 'SCHD', 'name': 'Schwab U.S. Dividend Equity ETF', 'asset_class': 'ETF', 'list': 'etf', 'source_engine': 'justhodl-regime-board', 'place': 1, 'also': [], 'side': 'long', 'px': 34.19, 'px_date': '2026-12-21', 'exp_3m': 0.0275, 'bad_3m': -0.0689, 'good_3m': 0.1202, 'reward_risk': 0.4, 'swing_y': 0.1565, 'weight': 0.25, 'why': ['In past months most like today it averaged +1.4% over the next 1 month.', 'It beat Treasury bills 61% of those times.'], 'against': ['The sell signals say watch it: a loss or trend rule fires on it.'], 'stop': 29.06, 'sell_rule': "Sell at the month end when it drops out of the regime board's first five funds, or when the market regime turns risk off.", 'rank': 1, 'sell_signal': {'v': 'Watch', 'why': 'Cut', 'date': '2026-12-21', 'ma200': 32.5833}, 'checklist': {'pass': 3, 'of': 8}, 'spark': [27.46, 27.66, 27.63, 27.91, 28.42, 28.62, 28.9, 29.17, 29.37, 29.82, 31.01, 31.35, 31.34, 31.56, 31.53, 31.51, 31.59, 31.13, 31, 30.87, 30.59, 30.64, 30.44, 30.51, 30.56, 30.56, 30.65, 31.03, 31.42, 31.31, 31.86, 31.66, 31.75, 31.8, 32.1, 32.83, 32.63, 32.37, 32.3, 32.26, 32.63, 31.86, 31.72, 31.93, 32.39, 32.34, 32.56, 33.04, 32.82, 33.29, 33.83, 33.56, 33.7, 34.27, 34.52, 35.09, 35.21, 34.83, 34.81, 34.8, 33.99, 34.33, 33.68, 33.28, 33.01, 32.66, 32.85, 33.04, 33.71, 34.24, 35.4, 35.12, 35.78, 36.21, 35.65, 35.93, 35.31, 33.94, 35.29, 35.33, 35.71, 35.18, 33.63, 33.69, 34.19]}, {'t': 'XLV', 'name': 'Health care', 'asset_class': 'ETF', 'list': 'etf', 'source_engine': 'justhodl-regime-board', 'place': 2, 'also': [], 'side': 'long', 'px': 178.08, 'px_date': '2026-12-21', 'exp_3m': 0.0282, 'bad_3m': -0.0719, 'good_3m': 0.1244, 'reward_risk': 0.39, 'swing_y': 0.1624, 'weight': 0.25, 'why': ['In past months most like today it averaged +1.4% over the next 1 month.', 'It beat Treasury bills 60% of those times.'], 'against': ["Only 44% of the board's 27 past picks of it beat Treasury bills.", 'The sell signals say watch it: a loss or trend rule fires on it.'], 'stop': 151.37, 'sell_rule': "Sell at the month end when it drops out of the regime board's first five funds, or when the market regime turns risk off.", 'rank': 2, 'sell_signal': {'v': 'Watch', 'why': 'Cut', 'date': '2026-12-21', 'ma200': 161.9912}, 'checklist': {'pass': 4, 'of': 9}, 'spark': [154.94, 155.8, 155.68, 155.04, 158.12, 156.74, 155.74, 158.29, 155.45, 154.74, 156.03, 156.32, 156, 157.67, 158.54, 157.42, 156.74, 152.7, 152.85, 151.01, 146.61, 144.7
- `02:40:56` sell pairs: [('UUP', 29.69, 'Hold'), ('FXF', 101.5, 'Sell'), ('FXY', 56.65, 'Sell'), ('FXE', 98.72, 'Sell'), ('FXB', 122.88, 'Sell'), ('FXA', 64.29, 'Sell'), ('AUDUSD', 0.6488, 'Watch'), ('EURUSD', 1.069, 'Sell'), ('GBPUSD', 1.2758, 'Sell'), ('USDCAD', 1.4376, 'Hold'), ('USDCHF', 0.8667, 'Hold'), ('USDJPY', 161.729, 'Hold')]
- `02:40:56` top-signals: resolved 587 of 1132
- `02:40:56` bottom-signals: resolved 543 of 1063
- `02:40:57` blackswan-watch: resolved 394 of 500
