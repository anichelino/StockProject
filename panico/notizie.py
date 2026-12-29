"""Avvisi sulle notizie, solo da fonti affidabili e gratis:
- SEC (autorita' di borsa USA): i comunicati obbligatori 8-K delle aziende (contratti, acquisizioni, vertici, attacchi informatici, conti);
- Reuters, Bloomberg, CNBC, Wall Street Journal, Financial Times, AP (per le crypto anche CoinDesk), cercate con Google News.

Il nome del titolo deve stare nel titolo della notizia, insieme a parole che indicano un fatto (contratto, divieto, miniera ferma...).
Opinioni, previsioni e riassunti di giornata si scartano. Una notizia ripetuta da piu' giornali parte una volta sola.
"""
import html, json, pathlib, re, time, urllib.parse
from concurrent.futures import ThreadPoolExecutor
import pandas as pd
import requests
import spiega

UA = {"User-Agent": "StockProject-alerts/1.0"}
FONTI = {"Reuters": "reuters.com", "Bloomberg": "bloomberg.com", "CNBC": "cnbc.com", "WSJ": "wsj.com", "Financial Times": "ft.com", "AP News": "apnews.com"}
FONTI_CRYPTO = {**FONTI, "CoinDesk": "coindesk.com"}
# titolo: (parole da cercare, come deve comparire nel titolo della notizia)
CERCA = {
    "AAPL": ("Apple", r"\bApple\b"), "GOOGL": ("Alphabet OR Google", r"\b(Alphabet|Google)\b"), "MSFT": ("Microsoft", r"\bMicrosoft\b"), "NVDA": ("Nvidia", r"\bNvidia\b"),
    "AMZN": ("Amazon", r"\bAmazon\b(?! (rainforest|river|basin|forest))"), "AVGO": ("Broadcom", r"\bBroadcom\b"), "META": ("Meta", r"\bMeta\b"), "TSM": ("TSMC", r"\b(TSMC|Taiwan Semiconductor)\b"),
    "TSLA": ("Tesla", r"\bTesla\b"), "LLY": ('"Eli Lilly" OR Lilly', r"\bLilly\b"), "ASML": ("ASML", r"\bASML\b"),
    "BTC-USD": ("bitcoin", r"\bbitcoin\b"), "ETH-USD": ("ethereum OR ether", r"\b(ethereum|ether)\b"), "SOL-USD": ("solana", r"\bsolana\b"), "XRP-USD": ("XRP OR Ripple", r"\b(XRP|Ripple)\b"), "BNB-USD": ("BNB OR Binance", r"\b(BNB|Binance)\b"),
    "SLV": ("silver", r"\bsilver\b(?! (medal|lining|screen|spoon))"), "CPER": ("copper", r"\bcopper\b"), "WEAT": ("wheat OR grains", r"\b(wheat|grains?)\b"), "COCO.L": ("cocoa", r"\bcocoa\b"),
    "UNG": ('"natural gas" OR LNG', r"\b(natural gas|natgas|LNG)\b"),
}
MATERIE = {"SLV", "CPER", "WEAT", "COCO.L", "UNG"}
CIK = dict(AAPL=320193, GOOGL=1652044, MSFT=789019, NVDA=1045810, AMZN=1018724, AVGO=1730168, META=1326801, TSLA=1318605, LLY=59478)      # ASML e TSMC sono straniere: niente 8-K
SEC = {"1.01": "Firmato un contratto importante", "1.02": "Chiuso in anticipo un contratto importante", "1.03": "Fallimento", "1.05": "Attacco informatico grave", "2.01": "Completata un'acquisizione o una vendita",
       "2.02": "Pubblicati i conti", "2.05": "Tagli e ristrutturazione", "2.06": "Svalutazione importante", "4.02": "Bilanci passati da correggere", "5.02": "Cambio fra dirigenti o consiglieri"}
OPINIONI = re.compile(r"\?|\||, more$|\bauthor$|^(why|how|what|who|when|is|are|can|will|should|the price of|check out|transcript|opinion|exclusive interview)\b|here'?s|price target|\banalysts?\b|\bcramer\b|\bpodcast\b|\bmovers\b|markets? wrap|\bcould\b|\bmight\b|"
                      r"stocks? to (buy|watch)|week ahead|year ahead|roundup|risk report|live updates|breakingviews|\boptions\b|\bcharts?\b|year in|\bbets?\b|\btraders?\b|\bstock(s)? (rise|fall|jump|slide|drop|gain)|^futures|profile and biography|stock price|\bformer\b|\brivals?\b|-backed\b", re.I)
VOCI = re.compile(r"in talks|\bweigh(s|ing)\b|consider(s|ing)|\bmulls?\b|\bplans? to\b|\bexplor(es|ing)\b|sources|people familiar|\bnear(s|ing)?\b .*deal|\bseeks?\b|report(s|edly)?\b", re.I)
_az = [("Contratto o accordo", "+", r"\b(contracts?|deals?|agreements?|pacts?|partnerships?|partners? with|orders? (from|for|worth)|supply (deal|agreement)|to supply|teams up|joint venture|licens(e|ing) (deal|agreement))\b"),
       ("Approvazione", "+", r"\b(approv(es?|ed|al)|clear(s|ed) by|wins? (fda|eu|us|court)|authoriz(es|ed))\b"),
       ("Acquisizione", "", r"\b(acquir(es?|ed|ing)|acquisition|takeover|merger|to buy|buys)\b"),
       ("Previsioni alzate", "+", r"\b(raises?|lifts?|boosts?|hikes?)\b.*\b(forecast|outlook|guidance|dividend|buyback)\b|\bbuyback\b|\bbeats?\b.*\b(estimates|expectations)\b|stock split"),
       ("Previsioni tagliate", "-", r"\b(cuts?|lowers?|slashes|trims)\b.*\b(forecast|outlook|guidance|output|production|dividend)\b|\bmisses\b|profit warning"),
       ("Divieti, dazi o limiti", "-", r"\b(bans?|banned|(export|chip|trade|china|ai) curbs?|export (controls?|rules?|limits?)|tariffs?|sanctions?|blacklist|restrict(s|ions?)?)\b"),
       ("Indagine o causa", "-", r"\b(probes?|investigat(es?|ion|ing)|lawsuits?|sues?|sued|charged|charges|fined?|antitrust|subpoena|settle(s|ment)?)\b"),
       ("Richiamo, incidente o attacco", "-", r"\b(recalls?|breach|hack(ed|s)?|cyberattack|outage|crash|fire at|halts?|suspends?|delays?|layoffs?|cuts? jobs|job cuts)\b"),
       ("Cambio ai vertici", "", r"\b(CEO|chief executive|CFO|chairman)\b.*\b(steps? down|resigns?|quits|ousted|fired|named|appoint(s|ed)|replace[sd]?|reinstat(es?|ed)|returns?|retires?)\b|\b(names|appoints|reinstates|ousts)\b.*\b(CEO|chief executive)\b")]
_cr = [("Fondi quotati (ETF)", "", r"\bETFs?\b"), ("Attacco o furto", "-", r"\b(hack(ed|s|ers)?|exploit|stolen|steals?|breach|theft)\b"), ("Leggi e autorita'", "", r"\b(SEC|CFTC|regulators?|law|bill|bans?|approv(es?|ed|al)|lawsuit|sues|charges|licen[cs]e|court|judge|pardon|settle(s|ment)?)\b"),
       ("Grandi acquisti o riserve", "+", r"\b(reserves?|treasury|buys?|bought|purchases?|accumulat\w+)\b"), ("Accordo o uso nuovo", "+", r"\b(deals?|agreements?|partnership|partners|adopts?|accepts?)\b"), ("Vendite o stop agli acquisti", "-", r"\b(sells?|sold|pauses?|outflows?|liquidat\w+|halts?|suspends?)\b")]
_ma = [("Produzione ferma o ridotta", "+", r"\b(mines?|smelters?|plants?|terminal|output|production|operations?|exports?)\b.*\b(halt(s|ed)?|strikes?|shut(s|down)?|closures?|suspend(s|ed)?|cuts?|falls?|drops?|disrupt\w*|force majeure|curb\w*)\b|\b(halts?|strike|shutdown|suspends?|outage)\b.*\b(mines?|smelters?|plants?|terminal|output|production|exports?|operations?)\b"),
       ("Divieti, dazi o quote", "", r"\b(bans?|quotas?|tariffs?|sanctions?|export (ban|limits?|curbs?|policy|dut(y|ies)|tax)|levy|import dut(y|ies)|retaliation)\b"), ("Meteo e raccolti", "", r"\b(crops?|harvests?|drought|frost|floods?|weather|heatwave|cold (snap|weather)|warm weather|el ni[nñ]o|disease|yields?)\b"),
       ("Domanda e offerta", "", r"\b(shortages?|deficit|surplus|glut|stockpiles?|inventor(y|ies)|supply|demand|grindings?|arrivals|reserves?)\b"), ("Contratto o accordo", "", r"\b(deals?|contracts?|agreements?|purchas(e|es|ed)|sales? to)\b")]
TIPI = {"az": _az, "cr": _cr, "ma": _ma}
TIPI = {k: [(n, s, re.compile(r, re.I)) for n, s, r in v] for k, v in TIPI.items()}
FONTE_SEC = "SEC, documento ufficiale dell'azienda"
VUOTE = set("the a an of to in on for and with as by at from its it is are be will up over after us u.s says say said new amid than more that this his her their into out about against".split())
FRESCA, AL_GIORNO, PER_TITOLO = pd.Timedelta(hours=6), 10, 2      # eta' massima di una notizia; tetto dei giornali in 24 ore, in tutto e per titolo (la SEC non ha tetto)


def gruppo(t):
    return "cr" if t.endswith("-USD") else "ma" if t in MATERIE else "az"


def tipo(t, titolo):
    """(tipo, segno, e' solo una voce?) oppure None se non e' un fatto che riguarda il titolo."""
    if not re.search(CERCA[t][1], titolo, 0 if t == "META" else re.I) or OPINIONI.search(titolo):
        return None
    for n, s, r in TIPI[gruppo(t)]:
        if r.search(titolo):
            return n, s, bool(VOCI.search(titolo))
    return None


def parole(titolo):
    return {re.sub(r"(ies|es|s|ed|ing)$", "", w) for w in re.findall(r"[a-z0-9.]+", titolo.lower().replace("-", " ")) if w not in VUOTE and len(w) > 1}


def uguali(a, b):
    a, b = parole(a), parole(b)
    return len(a & b) >= .5 * max(3, min(len(a), len(b)))


def giornali(t, ore=48):
    f = FONTI_CRYPTO if gruppo(t) == "cr" else FONTI
    q = f"({CERCA[t][0]}) ({' OR '.join('site:' + s for s in f.values())}) when:{max(1, round(ore / 24))}d"
    r = requests.get("https://news.google.com/rss/search?" + urllib.parse.urlencode(dict(q=q, hl="en-US", gl="US", ceid="US:en")), headers=UA, timeout=20)
    r.raise_for_status()
    out = []
    for x in re.findall(r"<item>(.*?)</item>", r.text, re.S):
        g = lambda k: html.unescape(m.group(1)) if (m := re.search(rf"<{k}[^>]*>(.*?)</{k}>", x, re.S)) else ""
        fonte = next((k for k in f if g("source").lower().startswith(k.lower())), None)
        titolo = re.sub(r"\s+-\s+[^-]+$", "", g("title")).strip()
        if fonte and (y := tipo(t, titolo)):
            out.append(dict(t=t, tipo=y[0], segno=y[1], voce=y[2], titolo=titolo, fonte=fonte, link=g("link"), quando=pd.to_datetime(g("pubDate"), utc=True)))
    return out


def sec(t, giorni=3):
    r = requests.get(f"https://data.sec.gov/submissions/CIK{CIK[t]:010d}.json", headers=UA, timeout=20)
    r.raise_for_status()
    x, out, da = r.json()["filings"]["recent"], [], pd.Timestamp.now("UTC") - pd.Timedelta(days=giorni)
    for i, f in enumerate(x["form"]):
        q = pd.to_datetime(x["acceptanceDateTime"][i], utc=True)
        if q < da:
            break
        v = [k for k in x["items"][i].split(",") if k in SEC]
        if f != "8-K" or not v:
            continue
        n = ". ".join(SEC[k] for k in v) + (" (con un nuovo debito: spesso e' un finanziamento)" if "1.01" in v and "2.03" in x["items"][i] else "")
        out.append(dict(t=t, tipo="Comunicato ufficiale", segno="-" if {"1.03", "1.05", "2.06", "4.02"} & set(v) else "", voce=False, titolo=n, fonte="SEC", quando=q, voci=v,
                        link=f"https://www.sec.gov/Archives/edgar/data/{CIK[t]}/{x['accessionNumber'][i].replace('-', '')}/{x['primaryDocument'][i]}"))
    return out


def estratto(n, lungo=260):
    """Le prime righe del comunicato, dopo il titolo della voce."""
    try:
        r = requests.get(n["link"], headers=UA, timeout=20)
        r.raise_for_status()
        x = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", re.sub(r"(?s)<(script|style|ix:header).*?</\1>", " ", r.text))))
        m = re.search(rf"Item\s*{re.escape(n['voci'][0])}\s*\.?(.*)", x, re.S)
        if not m:
            return ""
        s = m.group(1)
        i = re.search(r"\b(On|Effective|In|As)\b (January|February|March|April|May|June|July|August|September|October|November|December|connection)", s)
        s = s[i.start() if i and i.start() < 600 else 0:].strip()
        return s[:lungo].rsplit(" ", 1)[0] + "…" if len(s) > lungo else s
    except Exception as e:
        print(f"testo SEC non letto: {type(e).__name__}")
        return ""


def raccogli(ore=48):
    """Tutte le notizie buone, e quante fonti hanno risposto."""
    lavori, out, bene = [(giornali, t, ore) for t in CERCA] + [(sec, t, max(1, ore / 24)) for t in CIK], [], {"giornali": 0, "sec": 0}

    def fai(x):
        f, t, k = x
        for prova in range(2):
            try:
                return f.__name__, f(t, k)
            except Exception as e:
                err = f"{f.__name__} {t}: {type(e).__name__}"
                if getattr(getattr(e, "response", None), "status_code", 0) == 429:      # troppe richieste: non si insiste
                    break
                time.sleep(1.5)
        print(err)
        return f.__name__, None
    with ThreadPoolExecutor(4) as p:
        for k, r in p.map(fai, lavori):
            if r is not None:
                bene[k] += 1
                out += r
    return sorted(out, key=lambda n: n["quando"]), bene


def scegli(n, visti, ora):
    """Le notizie da mandare adesso. visti: [{t, tipo, titolo, fonte, q}] degli ultimi 7 giorni, viene aggiornato."""
    visti[:] = [v for v in visti if pd.Timestamp(v["q"]) > ora - pd.Timedelta(days=7)]
    out, ieri = [], ora - pd.Timedelta(hours=24)
    for x in n:
        if not ora - FRESCA <= x["quando"] <= ora + pd.Timedelta(minutes=10):
            continue
        s = x["fonte"] == "SEC"
        if any(v["link"] == x["link"] for v in visti):
            continue
        if not s:
            gia = next((v for v in visti if v["fonte"] != "SEC" and uguali(v["titolo"], x["titolo"])), None)
            if gia:
                k = next((y for y in out if y["titolo"] == gia["titolo"]), None)
                if k and x["t"] not in k["altri"] + [k["t"]]:       # la stessa notizia riguarda due titoli
                    k["altri"].append(x["t"])
                continue
            g = [v for v in visti if v["fonte"] != "SEC" and pd.Timestamp(v["q"]) > ieri]
            if len(g) >= AL_GIORNO or sum(v["t"] == x["t"] for v in g) >= PER_TITOLO:
                continue
        visti.append(dict(t=x["t"], tipo=x["tipo"], titolo=x["titolo"], fonte=x["fonte"], link=x["link"], q=ora.isoformat()))
        out.append(dict(x, altri=[]))
    return out


def testi(n, nome, prezzi, soldi):
    """Coppie (testo, indirizzo). prezzi: {titolo: (prezzo, % da ieri, % dal massimo di un anno)}"""
    out = []
    for x in n:
        s = {"+": "🟢 Di solito e' una buona notizia per il prezzo", "-": "🔴 Di solito pesa sul prezzo", "": "⚪ L'effetto sul prezzo puo' andare nei due sensi"}[x["segno"]]
        r = [f"📰 {' e '.join(nome(t) for t in [x['t']] + x['altri'])}: {x['tipo'].upper()}", ""]
        if x["fonte"] == "SEC":         # il titolo e' gia' in italiano, il testo no
            r.append(x["titolo"])
            if x.get("testo"):
                r += ["", f"\"{spiega.traduci(x['testo']) or x['testo']}\""]
        else:
            it = spiega.traduci(x["titolo"])
            r += [it, "", f"Originale: {x['titolo']}"] if it else [x["titolo"], "(traduzione non disponibile adesso)"]
        r += ["", f"Fonte: {FONTE_SEC if x['fonte'] == 'SEC' else x['fonte']}, {x['quando'].tz_convert('Europe/Rome'):%d/%m ore %H:%M}", "", s, f"💡 COSA PUO' SIGNIFICARE: {spiega.significato(x)}"]
        if x["voce"]:
            r.append("⚠ Per ora e' un'indiscrezione o un'intenzione, non un fatto confermato.")
        for t in [x["t"]] + x["altri"]:
            if t in prezzi:
                p, d, m = prezzi[t]
                r.append(f"Prezzo {nome(t)}: {soldi(p)} ({d:+.1f}% da ieri), {abs(m):.0f}% sotto il massimo di un anno")
        out.append(("\n".join(r + ["", "Traduzione e spiegazione sono automatiche e possono sbagliare: apri la notizia prima di decidere. Il prezzo spesso si e' gia' mosso. Non e' un consiglio di acquisto."]), x["link"]))
    return out


def leggi(f):
    f = pathlib.Path(f)
    return json.loads(f.read_text()) if f.exists() else []
