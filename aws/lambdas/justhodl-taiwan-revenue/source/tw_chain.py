"""The Taiwan companies whose monthly revenue reads the AI and computing hardware chain, by what they make.

Each entry: (company code, the name the exchange files it under, English name, role). The name is checked against the
exchange's own file on every run: a code whose filed name is not the one written here is left out and reported, so a
wrong code can never pass as another company. `LISTED_IN_US` names the few with a US-listed receipt.
"""
ROLES = ["Foundry", "Chip design", "Memory", "Packaging and test", "Substrates and boards", "Server makers", "PC and board makers",
         "Power and cooling", "Networking and connectors", "Server mechanics", "Chip equipment and test", "Distribution"]

CHAIN = [
    ("2330", "台積電", "TSMC", "Foundry"), ("2303", "聯電", "UMC", "Foundry"), ("5347", "世界", "Vanguard International Semiconductor", "Foundry"), ("6770", "力積電", "Powerchip (PSMC)", "Foundry"),
    ("2454", "聯發科", "MediaTek", "Chip design"), ("3661", "世芯-KY", "Alchip", "Chip design"), ("3443", "創意", "Global Unichip", "Chip design"), ("5274", "信驊", "Aspeed", "Chip design"),
    ("3034", "聯詠", "Novatek", "Chip design"), ("2379", "瑞昱", "Realtek", "Chip design"), ("3529", "力旺", "eMemory", "Chip design"),
    ("2408", "南亞科", "Nanya Technology", "Memory"), ("2344", "華邦電", "Winbond", "Memory"), ("2337", "旺宏", "Macronix", "Memory"),
    ("3711", "日月光投控", "ASE Technology", "Packaging and test"), ("2449", "京元電子", "King Yuan Electronics", "Packaging and test"), ("6239", "力成", "Powertech", "Packaging and test"),
    ("3037", "欣興", "Unimicron", "Substrates and boards"), ("8046", "南電", "Nan Ya PCB", "Substrates and boards"), ("3189", "景碩", "Kinsus", "Substrates and boards"),
    ("2383", "台光電", "Elite Material", "Substrates and boards"), ("6274", "台燿", "Taiwan Union Technology", "Substrates and boards"), ("6213", "聯茂", "ITEQ", "Substrates and boards"),
    ("2368", "金像電", "Gold Circuit Electronics", "Substrates and boards"), ("3044", "健鼎", "Tripod Technology", "Substrates and boards"),
    ("2317", "鴻海", "Hon Hai (Foxconn)", "Server makers"), ("2382", "廣達", "Quanta Computer", "Server makers"), ("3231", "緯創", "Wistron", "Server makers"),
    ("6669", "緯穎", "Wiwynn", "Server makers"), ("2356", "英業達", "Inventec", "Server makers"), ("3706", "神達", "MiTAC Holdings", "Server makers"),
    ("2324", "仁寶", "Compal", "PC and board makers"), ("4938", "和碩", "Pegatron", "PC and board makers"), ("2376", "技嘉", "Gigabyte", "PC and board makers"),
    ("2357", "華碩", "ASUS", "PC and board makers"), ("2377", "微星", "MSI", "PC and board makers"), ("2395", "研華", "Advantech", "PC and board makers"),
    ("2308", "台達電", "Delta Electronics", "Power and cooling"), ("2301", "光寶科", "Lite-On Technology", "Power and cooling"), ("3017", "奇鋐", "Asia Vital Components", "Power and cooling"),
    ("3324", "雙鴻", "Auras Technology", "Power and cooling"), ("3653", "健策", "Jentech Precision", "Power and cooling"),
    ("2345", "智邦", "Accton Technology", "Networking and connectors"), ("3533", "嘉澤", "Lotes", "Networking and connectors"), ("3665", "貿聯-KY", "BizLink", "Networking and connectors"),
    ("2059", "川湖", "King Slide Works", "Server mechanics"), ("8210", "勤誠", "Chenbro Micom", "Server mechanics"),
    ("2360", "致茂", "Chroma ATE", "Chip equipment and test"), ("6515", "穎崴", "WinWay Technology", "Chip equipment and test"), ("3131", "弘塑", "Grand Process Technology", "Chip equipment and test"),
    ("6187", "萬潤", "All Ring Tech", "Chip equipment and test"), ("3583", "辛耘", "Scientech", "Chip equipment and test"),
    ("3036", "文曄", "WT Microelectronics", "Distribution"), ("3702", "大聯大", "WPG Holdings", "Distribution"),
]

LISTED_IN_US = {"2330": "TSM", "2303": "UMC", "3711": "ASX"}

INDUSTRY_EN = {
    "水泥工業": "Cement", "食品工業": "Food", "塑膠工業": "Plastics", "紡織纖維": "Textiles", "電機機械": "Electric machinery", "電器電纜": "Electrical and cable",
    "化學工業": "Chemicals", "生技醫療業": "Biotech and medical", "玻璃陶瓷": "Glass and ceramics", "造紙工業": "Paper", "鋼鐵工業": "Iron and steel", "橡膠工業": "Rubber",
    "汽車工業": "Automobiles", "半導體業": "Semiconductors", "電腦及週邊設備業": "Computers and peripherals", "光電業": "Optoelectronics", "通信網路業": "Communications and networking",
    "電子零組件業": "Electronic components", "電子通路業": "Electronics distribution", "資訊服務業": "Information services", "其他電子業": "Other electronics",
    "建材營造": "Building and construction", "建材營造業": "Building and construction", "航運業": "Shipping and transport", "觀光事業": "Tourism", "觀光餐旅": "Tourism and hospitality",
    "金融保險業": "Finance and insurance", "金融業": "Finance", "貿易百貨": "Trading and retail", "貿易百貨業": "Trading and retail", "油電燃氣業": "Oil, gas and electricity",
    "綜合": "Conglomerates", "綠能環保": "Green energy", "數位雲端": "Digital and cloud", "運動休閒": "Sports and leisure", "居家生活": "Household goods", "其他": "Other", "其他業": "Other",
    "文化創意業": "Cultural and creative", "農業科技業": "Agricultural technology", "農業科技": "Agricultural technology", "電子商務業": "E-commerce", "電子商務": "E-commerce",
    "化學生技醫療": "Chemicals, biotech and medical", "電子工業": "Electronics", "存託憑證": "Depositary receipts", "管理股票": "Managed stocks",
}
