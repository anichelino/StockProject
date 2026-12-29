"""Avvisi dalla politica americana, da fonti pubbliche e gratis.

1. DECISIONI che muovono i prezzi, prese alla fonte: messaggi di Trump su Truth Social (copia pubblica trumpstruth.org), atti e schede della Casa Bianca,
   decisioni sui tassi della Fed, comunicati sul commercio (USTR); piu' Reuters, Bloomberg, Politico e Axios per il Congresso e i ministeri.
2. OPERAZIONI IN BORSA DEI DEPUTATI: i moduli ufficiali che la legge (STOCK Act) li obbliga a pubblicare entro 45 giorni (disclosures-clerk.house.gov).
   Il Senato blocca i programmi automatici, quindi i senatori mancano. I moduli scritti a mano non si leggono.
Copiare i deputati non ha dato vantaggi nel 2026 (studio_parlamento.py): i messaggi lo dicono.
"""
import csv, html, io, re, time, zipfile
import pandas as pd
import requests
from notizie import UA, uguali

FRESCA, AL_GIORNO, PER_TEMA = pd.Timedelta(hours=6), 6, 2
CHIP, BIG = ["NVDA", "AVGO", "TSM", "ASML"], ["AAPL", "GOOGL", "AMZN", "META", "MSFT"]
_su = r"\b(impos\w+|rais(e|es|ed|ing)|increas\w+|hik(e|es|ed|ing)|threat\w*|slap\w*|ban(s|ned|ning)?|block(s|ed|ing)?|restrict\w*|crack\w* down|strikes?|attack\w*|launched|adjusting imports)\b"
_giu = r"\b(remov\w+|cut(s|ting)?|lower\w*|reduc\w+|exempt\w*|paus\w+|suspend\w*|delay\w*|postpon\w*|lift\w*|eas(e|es|ing)|roll\w* back|truce|deal|agreement|allow\w*|approv\w+|struck down|refund\w*|will not sign|not going to sign|reserve|purchas\w+|ceasefire|peace|clears?)\b"
# (tema, cosa deve comparire, titoli, significato se la misura arriva o si inasprisce, significato se si allenta o non si capisce il verso)
TEMI = [
    ("Dazi o limiti sui chip", r"\bexport controls?\b|(?=.*\b(semiconductors?|chips?|chipmakers?|nvidia|tsmc|asml)\b)(?=.*\b(tariffs?|export (controls?|curbs?|rules?|licen[cs]es?|ban)|section 232|restrict\w*|curbs?|ban(s|ned)?|imports?)\b)", CHIP,
     "chip piu' cari o meno vendite, soprattutto in Cina: di solito pesa su Nvidia, Broadcom, TSMC e ASML.", "piu' vendite possibili, soprattutto in Cina: di solito aiuta Nvidia, Broadcom, TSMC e ASML."),
    ("Prezzi dei farmaci", r"\b(drug (prices?|pricing|makers?)|prescription drugs?|pharmaceuticals?|most[- ]favou?red[- ]nation|trumprx|medicare (price|negotiat\w+)|glp-?1|obesity drugs?|weight[- ]loss drugs?)\b", ["LLY", "JNJ"],
     "prezzi piu' bassi o dazi sui farmaci vogliono dire meno guadagni: di solito pesa su Eli Lilly, Johnson & Johnson e Roche.", "un accordo toglie incertezza e puo' allargare le vendite: spesso aiuta Eli Lilly e gli altri farmaceutici."),
    ("Rame e metalli", r"(?=.*\b(copper|silver|critical minerals?|metals)\b)(?=.*\b(tariffs?|imports?|stockpile|reserve|export|section 232|deal|agreement)\b)", ["CPER", "SLV"],
     "un dazio di solito fa salire il prezzo negli Stati Uniti, ma puo' frenare la domanda: il rame si muove molto in poche ore.", "se il dazio cade o l'offerta cresce, il prezzo americano di solito scende in fretta."),
    ("Gas naturale", r"\b(natural gas|lng)\b", ["UNG"], "piu' esportazioni o meno offerta: di solito il gas americano sale.", "piu' trivellazioni e gasdotti vogliono dire piu' offerta: col tempo il prezzo tende a scendere."),
    ("Petrolio e sanzioni", r"(?=.*\b(oil|crude|opec|petroleum|hormuz|iran|venezuela|russian energy|gasoline)\b)(?=.*\b(sanctions?|strikes?|attack\w*|blockade|reserve|drill\w*|embargo|output|exports?|deal|ceasefire|prices?|tariffs?|war|bomb\w*|hormuz)\b)", ["USO", "XOM", "GLD"],
     "il rischio che arrivi meno petrolio di solito fa salire greggio, Exxon e oro, e pesa sulle azioni.", "meno tensione o piu' petrolio: di solito il greggio scende e le azioni respirano."),
    ("Grano e agricoltura", r"(?=.*\b(wheat|grains?|farmers?|agricultural|crops?|cocoa|fertili[sz]er)\b)(?=.*\b(tariffs?|exports?|purchas\w+|buy\w*|deal|agreement|imports?|aid|trade)\b)", ["WEAT", "COCO.L"],
     "nuovi dazi possono frenare le vendite americane: di solito pesa sul grano, mentre rincara il cacao, che si importa.", "piu' acquisti di raccolti americani: di solito aiuta il prezzo del grano."),
    ("Crypto", r"\b(bitcoin|crypto\w*|stablecoins?|digital assets?|clarity act|genius act)\b", ["BTC-USD", "ETH-USD", "SOL-USD", "XRP-USD"],
     "regole piu' dure o indagini di solito pesano su Bitcoin e ancora di piu' sulle altre crypto.", "regole piu' chiare o acquisti pubblici di solito aiutano Bitcoin e le altre; spesso pero' il prezzo sale prima e scende alla notizia."),
    ("Grandi aziende di internet", r"(?=.*\b(big tech|google|alphabet|apple|amazon|meta|facebook|microsoft|digital services? tax\w*|app stores?)\b)(?=.*\b(antitrust|break\w* up|monopoly|lawsuit|sue[sd]?|tax\w*|regulat\w+|section 230|tariffs?|fine[sd]?|probe|investigat\w+)\b)", BIG,
     "cause, tasse o divieti di solito pesano sull'azienda nominata; l'effetto pieno arriva dopo mesi o anni.", "un ostacolo in meno: di solito aiuta l'azienda nominata."),
    ("Intelligenza artificiale e data center", r"\b(artificial intelligence|AI (action plan|preemption|moratorium|infrastructure|regulation|bill|executive order)|data cent(er|re)s?|stargate)\b", ["NVDA", "AVGO", "MSFT", "GOOGL"],
     "regole, limiti o costi in piu' per i data center possono frenare gli ordini di chip.", "piu' data center vuol dire piu' ordini di chip: di solito aiuta Nvidia e Broadcom."),
    ("Auto elettriche e guida automatica", r"\b(electric vehicles?|EVs?|EV (tax )?credits?|robotaxis?|self-driving|autonomous vehicles?|tesla|elon musk|(auto|cars?|automobile) tariffs?)\b", ["TSLA"],
     "meno aiuti, piu' dazi o piu' controlli di solito pesano su Tesla.", "regole piu' morbide sulla guida automatica o meno dazi di solito aiutano Tesla."),
    ("Difesa e guerra", r"\b(defen[sc]e (spending|budget|contracts?)|military (strike|operation|action)|precision strike|golden dome|ndaa|missile defen[sc]e|declar\w+ war|invasion|ceasefire|peace (deal|agreement))\b", ["LMT", "GLD", "USO"],
     "la tensione di solito aiuta oro, petrolio e aziende della difesa come Lockheed, e pesa sulle azioni in generale.", "la pace di solito fa scendere oro e petrolio e aiuta le azioni."),
    ("Banche e carte", r"\b(credit card (interest|rates?|cap|fees?|competition)|swipe fees?|interchange|bank (capital|deregulation)|capital requirements?|basel)\b", ["JPM", "V"],
     "un tetto a tassi o commissioni vuol dire meno guadagni per JPMorgan e Visa.", "regole meno severe lasciano piu' soldi alle banche: di solito aiuta JPMorgan."),
    ("Tassi e Federal Reserve", r"\b(fomc statement|federal reserve chair|fed chair|(powell|fed|federal reserve|interest rates?)\b.*\b(cut|lower|fire[ds]?|remov\w+|resign\w*|too late|replace\w*|nominat\w+|rates?))\b", ["AAPL", "NVDA", "GLD", "BTC-USD"],
     "tassi piu' alti di solito pesano su azioni di crescita, oro e crypto.", "tassi piu' bassi di solito aiutano azioni di crescita, oro e crypto; se pero' si teme per l'indipendenza della Fed sale soprattutto l'oro."),
    ("Dazi in generale", r"(?=.*(\btariffs?\b|\breciprocal trade\b|\btrade (deal|war|truce|agreement)\b))(?=.*\b(china|chinese|xi|eu|europe\w*|mexico|canada|japan|korea|taiwan|india|vietnam|switzerland|brazil|all countries|every country|global|universal|baseline|supreme court|steel|alumini?um|furniture|autos?)\b)", ["AAPL", "AMZN", "NVDA", "CAT"],
     "merci piu' care e paura di ritorsioni: di solito scendono le azioni, soprattutto chi produce in Asia come Apple.", "meno dazi o un accordo: di solito e' un sollievo per le azioni."),
]
TEMI = [(n, re.compile(r, re.I | re.S), t, a, b) for n, r, t, a, b in TEMI]
NUOVA_STRETTA, ALLENTA = re.compile(_su, re.I), re.compile(_giu, re.I)
SCARTA = re.compile(r"presidential message on|proclaim\w* .*(day|week|month)|nominations? sent|flag|remarks? by|\?$|what they are saying|\bpoll\b|newsmax|endorse\w*|rally|\bbook\b|fake news|opinion|here'?s|analysis|\bcould\b|\bmight\b|stocks? (rise|fall|slip|gain)|futures|wall street|week|\|", re.I)


def _togli(x):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", html.unescape(re.sub(r"<!\[CDATA\[|\]\]>", "", x))))).strip()


def voci(url, params=None):
    r = requests.get(url, params=params, headers=UA, timeout=25)
    r.raise_for_status()
    out = []
    for x in re.findall(r"<item>(.*?)</item>", r.content.decode("utf-8", "replace"), re.S):
        g = lambda k: _togli(m.group(1)) if (m := re.search(rf"<{k}(?: [^>]*)?>(.*?)</{k}>", x, re.S)) else ""
        out.append(dict(titolo=g("title"), corpo=g("description"), link=g("link"), sorgente=g("source"), quando=pd.to_datetime(g("pubDate"), utc=True, errors="coerce")))
    return [v for v in out if pd.notna(v["quando"])]


def tema(testo):
    return next(((n, t, a, b) for n, r, t, a, b in TEMI if r.search(testo)), None)


def verso(testo):
    """'+' = stretta o tensione, '-' = allentamento, '' = non si capisce: meglio dirlo che sbagliare."""
    limiti = re.search(r"export controls?|restrict\w*|tariffs?|curbs?", testo, re.I)
    if limiti and re.search(r"\b(not (going to )?sign|won'?t sign|veto(es|ed)?)\b", testo, re.I):
        return "-"
    if limiti and re.search(r"\bsign(s|ed)?\b.*\b(export controls?|restrict\w*|curbs?)\b", testo, re.I):
        return "+"
    if len(testo) < 200 and re.search(r"\b(unless|refus\w+|reject\w*|no|not|without|den(y|ies|ied)|despite|if|fails?)\b|n'?t\b", testo, re.I):
        return ""
    a, b = len(NUOVA_STRETTA.findall(testo)), len(ALLENTA.findall(testo))
    return "+" if a > b else "-" if b > a else ""


# di Trump contano solo gli annunci (ho firmato, ho ordinato, da domani...), non gli sfoghi
FATTO = re.compile(r"\b(I|we) (have|am|are|will|'?ve|just|hereby)\b.{0,40}\b(sign\w*|direct\w*|order\w*|authoriz\w*|impos\w*|instruct\w*|agree\w*|approv\w*|charg\w*|put(ting)?|rais\w*|lower\w*|increas\w*|reduc\w*|remov\w*|suspend\w*|paus\w*|nominat\w*|appoint\w*|launch\w*|allow\w*|terminat\w*|not going to sign|reached|concluded|sanction\w*)\b"
                   r"|\bat my direction\b|\beffective (immediately|today|tomorrow|january|february|march|april|may|june|july|august|september|october|november|december)\b|\b(is|are) (now )?in effect\b|\bhas (just )?(agreed|been (signed|reached|completed))\b|\bdeal (is|has been) (done|complete\w*|reached|signed)\b|\btariffs? (of|will|on)\b.*\b(will|starting|effective)\b", re.I | re.S)


def _truth():
    out = []
    for v in voci("https://www.trumpstruth.org/feed"):
        x = re.sub(r"https?://\s?\S+|View (image|video)", "", v["corpo"]).strip()
        if len(x) > 60 and not x.startswith("RT") and FATTO.search(x):
            out.append(dict(v, titolo=x, fonte="Trump su Truth Social", cerca=x[:600]))
    return out


def _casa_bianca():
    out = {}
    for u in ("https://www.whitehouse.gov/presidential-actions/feed/", "https://www.whitehouse.gov/news/feed/"):
        for v in voci(u):
            if re.search(r"/(presidential-actions|fact-sheets)/", v["link"]):
                out[v["link"]] = dict(v, titolo=re.sub(r"^Fact Sheet: ", "", v["titolo"]), fonte="Casa Bianca", cerca=v["titolo"])
    return list(out.values())


def _fed():
    out = []
    for v in voci("https://www.federalreserve.gov/feeds/press_all.xml"):
        if re.search(r"FOMC statement|discount rate|Chair", v["titolo"]):
            out.append(dict(v, fonte="Federal Reserve", cerca=v["titolo"]))
    return out


def _ustr():
    return [dict(v, fonte="Ufficio USA per il commercio (USTR)", cerca=v["titolo"]) for v in voci("https://ustr.gov/rss.xml") if re.search(r"\btariffs?\b|section (232|301)|agreement|framework|trade deal", v["titolo"], re.I) and not re.search(r"workers.? rights|praise|statement", v["titolo"], re.I)]


CERCHE = ("(Trump OR \"White House\" OR Congress OR Senate) (tariffs OR \"executive order\" OR sanctions OR \"export controls\" OR crypto OR \"drug prices\")",
          "(FTC OR \"Justice Department\" OR \"US judge\" OR \"Supreme Court\" OR Fed) (Google OR Apple OR Amazon OR Meta OR Tesla OR tariffs OR nominee OR rates)")
COMPIUTI = re.compile(r"\b(signs?|signed|impos(es|ed)|passes|passed|approves?d?|announces?d?|orders|ordered|bans|banned|lifts|lifted|exempts?|awards?|finali[sz]es|blocks|clears|strikes? down|rules|unveils?|suspends|raises|cuts|delays|extends|names|nominates|fires|holds|sues|agrees?|agreed|launches|scraps|drops|vetoes|allows|grants|sanctions (?=[A-Z]))\b")


def _giornali():
    out, siti = {}, "(site:reuters.com OR site:bloomberg.com OR site:politico.com OR site:axios.com)"
    for i, c in enumerate(CERCHE):
        time.sleep(2 if i else 0)
        for v in voci("https://news.google.com/rss/search", dict(q=f"{c} {siti} when:2d", hl="en-US", gl="US", ceid="US:en")):
            f = next((k for k in ("Reuters", "Bloomberg", "Politico", "Axios") if v["sorgente"].lower().startswith(k.lower())), None)
            t = re.sub(r"\s+-\s+[^-]+$", "", v["titolo"]).strip()
            if f and COMPIUTI.search(t) and re.search(r"\b(Trump|White House|U\.?S\.?|Senate|House|Congress|Fed|FTC|FDA|DOJ|Justice|Commerce|Treasury|Pentagon|Supreme Court|judge|court|Medicare|SEC|CFTC)\b", t):
                out[v["link"]] = dict(v, titolo=t, fonte=f, cerca=t)
    return list(out.values())


FONTI = {"Truth Social": _truth, "Casa Bianca": _casa_bianca, "Fed": _fed, "USTR": _ustr, "giornali": _giornali}


def raccogli():
    out, male = [], []
    for n, f in FONTI.items():
        try:
            v = f()
        except Exception as e:
            print(f"politica, {n}: {type(e).__name__}")
            male.append(n)
            continue
        for x in v:
            if not SCARTA.search(x["titolo"][:300]) and (k := tema(x["cerca"])):
                out.append(dict(x, tema=k[0], titoli=k[1], su=k[2], giu=k[3], verso=verso(x["cerca"])))
    return sorted(out, key=lambda x: x["quando"]), male


def scegli(n, visti, ora):
    visti[:] = [v for v in visti if pd.Timestamp(v["q"]) > ora - pd.Timedelta(days=7)]
    out, ieri = [], ora - pd.Timedelta(hours=24)
    for x in n:
        if not ora - FRESCA <= x["quando"] <= ora + pd.Timedelta(minutes=10):
            continue
        k = x["titolo"][:200]
        g = [v for v in visti if pd.Timestamp(v["q"]) > ieri]
        if any(v["link"] == x["link"] or uguali(v["titolo"], k) for v in visti) or len(g) >= AL_GIORNO or sum(v["tema"] == x["tema"] for v in g) >= PER_TEMA:
            continue
        visti.append(dict(tema=x["tema"], titolo=k, link=x["link"], q=ora.isoformat()))
        out.append(x)
    return out


def tassi(link):
    """Cosa ha deciso la Fed, dal testo ufficiale."""
    try:
        r = requests.get(link, headers=UA, timeout=20)
        r.raise_for_status()
        m = re.search(r"decided to (lower|raise|maintain)[^.]*?federal funds rate[^.]*?(?:percent|\.)", _togli(r.text), re.I)
        return {"lower": "-", "raise": "+", "maintain": "="}[m.group(1).lower()] if m else ""
    except Exception as e:
        print(f"testo Fed non letto: {type(e).__name__}")
        return ""


def corto(x, n=380):
    return x if len(x) <= n else x[:n].rsplit(" ", 1)[0] + "…"


def significato(x):
    if x["fonte"] == "Federal Reserve" and "FOMC" in x["titolo"]:
        d = tassi(x["link"])
        return {"-": "la Fed ha abbassato i tassi. " + x["giu"].capitalize(), "+": "la Fed ha alzato i tassi. " + x["su"].capitalize(),
                "=": "la Fed ha lasciato i tassi fermi. Conta il tono: se fa capire che li abbassera', di solito salgono azioni, oro e crypto."}.get(d, x["giu"])
    if x["verso"] == "+":
        return x["su"]
    if x["verso"] == "-":
        return x["giu"]
    return f"dal testo non si capisce il verso. Se e' una stretta: {x['su']} Se e' un allentamento: {x['giu']}"


def testi(n, nome, prezzi, soldi, traduci):
    out = []
    for x in n:
        t = corto(x["titolo"])
        it = traduci(t)
        r = [f"🏛 POLITICA USA: {x['tema'].upper()}", "", it or t]
        if it:
            r += ["", f"Originale: {corto(t, 160)}"]
        else:
            r += ["", "(traduzione non disponibile adesso)"]
        r += [f"Fonte: {x['fonte']}, {x['quando'].tz_convert('Europe/Rome'):%d/%m ore %H:%M}", "", f"💡 COSA PUO' SIGNIFICARE: {significato(x)}"]
        r += [f"   {nome(k)}: {soldi(prezzi[k][0])} ({prezzi[k][1]:+.1f}% da ieri)" for k in x["titoli"] if k in prezzi]
        if x["fonte"].startswith("Trump"):
            r.append("⚠ E' un messaggio, non ancora una legge: spesso poi cambia o viene rinviato.")
        out.append(("\n".join(r + ["", "La spiegazione segue regole fisse sul tema, non legge tutto il testo: apri la fonte prima di decidere. Non e' un consiglio."]), x["link"]))
    return out


# ---------------------------------------------------------------- deputati
CAMERA = "https://disclosures-clerk.house.gov/public_disc/"
_op = re.compile(r"\(([A-Z][A-Z.\-/]{0,6})\)\s*\[(ST|OP)\]\s*(P|S \(partial\)|S)\s+(\d\d/\d\d/\d{4})\s*(\d\d/\d\d/\d{4})\s*\$([\d,]+)\s*-\s*\$?([\d,]+)?", re.S)
MINIMO, VECCHIA = 15001, 60         # solo operazioni da almeno 15 mila dollari, fatte negli ultimi 60 giorni


def moduli(anno):
    r = requests.get(f"{CAMERA}financial-pdfs/{anno}FD.zip", headers=UA, timeout=30)
    r.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        righe = csv.DictReader(io.StringIO(z.read(f"{anno}FD.txt").decode("utf-8-sig")), delimiter="\t")
        return [dict(id=x["DocID"].strip(), chi=f"{x['First']} {x['Last']}".strip(), stato=x["StateDst"][:2], pub=pd.Timestamp(x["FilingDate"]), anno=anno) for x in righe if x["FilingType"] == "P"]


def operazioni(m, seguiti):
    """Le operazioni grandi e recenti sui titoli seguiti. None se il modulo e' un'immagine."""
    import pypdf
    r = requests.get(pdf(m), headers=UA, timeout=30)
    r.raise_for_status()
    t = "\n".join(p.extract_text() for p in pypdf.PdfReader(io.BytesIO(r.content)).pages).replace("\x00", "")
    if len(t) < 300:
        return None
    out = {}
    for a in _op.finditer(t):
        k, da, d = a[1].replace(".", "-").replace("/", "-"), int(a[6].replace(",", "")), pd.Timestamp(a[4])
        if k in seguiti and da >= MINIMO and m["pub"] - d <= pd.Timedelta(days=VECCHIA):
            out[k, a[3][0], a[2], d, da] = dict(t=k, op=a[3][0], opzione=a[2] == "OP", data=d, da=da, a=int(a[7].replace(",", "")) if a[7] else None)
    return list(out.values())


def pdf(m):
    return f"{CAMERA}ptr-pdfs/{m['anno']}/{m['id']}.pdf"


def somma(o):
    f = lambda x: f"{x / 1e6:g} milion{'e' if x == 1e6 else 'i'}" if x >= 1e6 else f"{round(x / 1000)} mila"
    di = "di dollari" if (o["a"] or o["da"]) >= 1e6 else "dollari"
    return f"fra {f(o['da'] - 1)} e {f(o['a'])} {di}" if o["a"] else f"oltre {f(o['da'] - 1)} {di}"


def fa(g):
    return "dichiarato il giorno stesso" if g <= 0 else "dichiarato dopo 1 giorno" if g == 1 else f"dichiarato dopo {g} giorni"


def testo_deputato(m, ops, nome, prezzi, soldi):
    r = ["🏛 UN DEPUTATO USA HA DICHIARATO OPERAZIONI IN BORSA", "", f"▶ {m['chi']} ({m['stato']})"]
    for o in sorted(ops, key=lambda o: -o["da"])[:8]:
        r.append(f"{'🟢 ha comprato' if o['op'] == 'P' else '🔴 ha venduto'} {'opzioni su ' if o['opzione'] else ''}{nome(o['t'])}, {somma(o)}, il {o['data']:%d/%m} ({fa((m['pub'] - o['data']).days)})")
        if o["t"] in prezzi:
            r.append(f"   ora {soldi(prezzi[o['t']][0])} ({prezzi[o['t']][1]:+.1f}% da ieri)")
    buy = {o["op"] for o in ops}
    r += ["", "💡 COSA PUO' SIGNIFICARE: " + ("chi compra si aspetta che salga" if buy == {"P"} else "chi vende spesso incassa un guadagno o ha bisogno di soldi, non sempre vede guai" if buy == {"S"} else "sta spostando soldi da un titolo all'altro") + ", ma la notizia arriva tardi.",
          "Nel 2026 chi li ha copiati il giorno della pubblicazione ha battuto la borsa nel mese dopo circa 5 volte su 10, come tirando una moneta.", "Non e' un consiglio."]
    return "\n".join(r)
