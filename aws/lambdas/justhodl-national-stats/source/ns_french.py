"""French table labels said in English (Morocco, West and Central Africa): one rule a kind of label, the most particular first.
A label no rule knows stays as its office wrote it."""
import re
import unicodedata

RULES = [(re.compile(a), b) for a, b in (
    (r"^(ensemble|total|indice (global|general|d'ensemble)|general|global)$", "Total"), (r"^urbain", "Urban"), (r"^rural", "Rural"), (r"^prive$", "Private"), (r"^public$", "Public"), (r"^national", "National"),
    (r"^(\d+) et plus", r"\1 and over"), (r"^(\d+) ?- ?(\d+)( ans)?$", r"\1-\2"), (r"^femmes?$", "Women"), (r"^hommes?$", "Men"),
    (r"taux de croissance du (gdp|pib)", "GDP growth"), (r"(gdp|pib) hors extraction", "GDP without mining"), (r"(gdp|pib) hors agri", "GDP without farming"), (r"(gdp|pib) non agricole", "GDP without farming"),
    (r"produit interieur brut|^(gdp|pib)\b", "GDP"), (r"total des valeurs? ajoutees?|^valeur ajoutee", "Gross value added"), (r"impots.*subventions|impots et taxes nets|taxes nettes", "Taxes less subsidies on products"),
    (r"consommation finale des administ|final consumption du secteur public|consommation publique", "Government consumption"), (r"consommation finale des menages|final consumption - privee|consommation privee|consumption of households", "Household consumption"),
    (r"consommation finale", "Final consumption"), (r"formation brute de capital fixe.*(publique|public)", "Fixed investment, public"), (r"formation brute de capital fixe.*prive", "Fixed investment, private"),
    (r"formation brute de capital fixe", "Fixed investment"), (r"formation brute de capital", "Investment"), (r"variation de(s)? stocks", "Change in inventories"),
    (r"(ex|im)portations? .*biens et services", r"\1ports of goods and services"), (r"(ex|im)portations? (des|de) biens", r"\1ports of goods"), (r"(ex|im)portations? (des|de) services", r"\1ports of services"),
    (r"produits alimentaires.*non.alcoolis", "Food and non-alcoholic drinks"), (r"(boissons|drinks).*alcoolis.*tabac|alcoholic drinks.*tabac", "Alcoholic drinks and tobacco"), (r"habillement et chaussures|clothing and footwear", "Clothing and footwear"),
    (r"^logement|^\(04\)", "Housing, water, gas, electricity and other fuels"), (r"^meubles|ameublement", "Furniture and household goods"), (r"^sante$", "Health"), (r"loisirs", "Recreation and culture"), (r"restaurants et hotels|hotels et restaurants|hebergement", "Hotels and restaurants"),
    (r"biens et services divers", "Other goods and services"), (r"^enseignement|^education$", "Education"), (r"^communications?$", "Communication"), (r"^transports?$", "Transport"), (r"finance et assurance|services financiers", "Finance and insurance"),
    (r"pain et cereales", "Bread and cereals"), (r"cereales non transf", "Unprocessed cereals"), (r"farines", "Flour and semolina"), (r"poissons? et fruits de mer|poissons", "Fish and seafood"), (r"lait, fromage", "Milk, cheese and eggs"), (r"huiles? et graisses", "Oils and fats"),
    (r"legumes frais en feuilles", "Fresh leafy vegetables"), (r"legumes frais", "Fresh vegetables"), (r"legumes secs", "Dried vegetables"), (r"^legumes", "Vegetables"), (r"^fruits", "Fruit"), (r"^viandes?", "Meat"), (r"tubercules", "Tubers and plantains"), (r"^sucre", "Sugar, jam, honey, chocolate and sweets"),
    (r"cafe, the", "Coffee, tea and cocoa"), (r"tabac et stup", "Tobacco"), (r"^produits? frais", "Fresh products"), (r"carburants? et lubrifiants?", "Fuels and lubricants"), (r"^energie$", "Energy"), (r"hors energie|hors produits", "Core (without energy and fresh products)"),
    (r"industrie de transformation: cokefaction|cokefaction et", "Coke, refining and chemicals"), (r"hors .*cokefaction", "Manufacturing without refining"), (r"ordinateurs", "Computers, electronics and electrical goods"), (r"equipements electriques", "Electrical equipment"),
    (r"produits pharmaceutiques", "Medicines"), (r"produits? chimiques", "Chemicals"), (r"caoutchouc", "Rubber, plastics and other mineral products"), (r"articles? en bois", "Wood, paper and printing"), (r"textiles", "Textiles, clothing and leather"),
    (r"metallurgi|metalurgi|metaux", "Metals and metal products"), (r"machines et (de )?mat", "Machinery"), (r"materiel de transport", "Vehicles and transport equipment"), (r"(produits alimentaires|boissons).*tabac|agro.?alimentaire", "Food, drinks and tobacco"),
    (r"autres activites de fabrication", "Other manufacturing"), (r"industries? manufacturieres?|industries? de transformation|activites de fabrication", "Manufacturing"), (r"minerais metalliques", "Metal ores"), (r"autres activites extractives", "Other mining"),
    (r"extracti", "Mining"), (r"^agriculture.*(peche|foret|sylvi|annexes)|^agriculture", "Farming and forestry"), (r"peche|aquaculture", "Fishing"), (r"elevage", "Livestock"), (r"distribution d.*electricite.*eau", "Electricity, gas and water"),
    (r"distribution d.*electricite", "Electricity and gas"), (r"distribution d.*eau", "Water and waste"), (r"postes et tele|information et|communication et info", "Information and communication"), (r"transports? et", "Transport and storage"),
    (r"^commerce|^trade", "Trade and repair"), (r"immobilier", "Real estate"), (r"recherches? et dev|services principalement rendu", "Research and business services"), (r"soutien aux entreprises", "Business support"), (r"financi", "Finance and insurance"),
    (r"administration publique.*(sante|education)", "Public administration, health and education"), (r"administration|securite sociale", "Public administration"), (r"education|enseignement", "Education, health and social work"), (r"sante humaine|^sante", "Health and social work"),
    (r"^construction|batiment", "Construction"), (r"autres services", "Other services"), (r"^services", "Services"), (r"menages", "Households"))]


def plain(t):
    return "".join(c for c in unicodedata.normalize("NFD", t.replace("\u2019", "'")) if unicodedata.category(c) != "Mn").lower()


def french(label):
    """One label in English; a base year and '(nominal)' or '(reel)' are kept."""
    t = plain(label).strip(" .\u2026:-")
    base = re.search(r"base 100 ?: ?(annee )?(\d{4})", t)
    if base and base.start() == 0:
        return "%s = 100" % base.group(2)
    t = re.sub(r"^\(\d+\)\s*", "", t)
    tail = ", current prices" if "nominal" in t else ", constant prices" if re.search(r"\breel", t) else ""
    t = re.sub(r"[, ]*\(?(nominal|reel)\)?\s*$", "", t)
    for rx, en in RULES:
        m = rx.search(t)
        if m:
            s = m.expand(en)
            return s[:1].upper() + s[1:] + tail
    return label
