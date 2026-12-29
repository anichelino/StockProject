"""Traduzione in italiano (MyMemory, gratis, 5000 caratteri al giorno senza iscrizione) e spiegazione semplice di cosa puo' voler dire una notizia."""
import html
import requests

LUNGO = 480       # byte per richiesta accettati dal servizio
_fatte = {}


def traduci(x):
    """Testo italiano, oppure '' se il servizio non risponde o ha finito la quota di oggi."""
    x = " ".join(x.split())
    if not x or x in _fatte:
        return _fatte.get(x, "")
    pezzi, p = [], ""
    for w in x.split(" "):
        if len(f"{p} {w}".encode()) > LUNGO:
            pezzi.append(p)
            p = w
        else:
            p = f"{p} {w}".strip()
    out = []
    try:
        for q in pezzi + [p]:
            r = requests.get("https://api.mymemory.translated.net/get", params=dict(q=q, langpair="en|it"), headers={"User-Agent": "StockProject-alerts/1.0"}, timeout=15)
            r.raise_for_status()
            d = r.json()
            y = html.unescape(d["responseData"]["translatedText"] or "")
            if str(d["responseStatus"]) != "200" or d.get("quotaFinished") or "MYMEMORY WARNING" in y.upper() or not y:
                raise ValueError("quota finita o risposta vuota")
            out.append(y)
    except Exception as e:
        print(f"traduzione non riuscita: {type(e).__name__}")
        return ""
    _fatte[x] = " ".join(out)
    return _fatte[x]


AZ = {
    "Contratto o accordo": "piu' vendite in arrivo, quindi in teoria buono per il prezzo. Conta quanto e' grande rispetto all'azienda: per un gigante un contratto da pochi miliardi cambia poco.",
    "Approvazione": "un ostacolo in meno: puo' vendere un prodotto o chiudere un affare. Di solito aiuta, soprattutto se non era scontata.",
    "Acquisizione": "se e' lei a comprare, il prezzo spesso scende un po' all'inizio perche' spende molto. Se e' lei a essere comprata, di solito sale verso il prezzo offerto.",
    "Previsioni alzate": "l'azienda guadagna piu' del previsto o restituisce soldi ai soci: di solito il prezzo sale, se non era gia' atteso.",
    "Previsioni tagliate": "l'azienda si aspetta meno guadagni: di solito il prezzo scende subito, e a volte continua per settimane.",
    "Divieti, dazi o limiti": "meno vendite o costi piu' alti: di solito pesa sul prezzo. Se invece un limite viene tolto, l'effetto e' il contrario.",
    "Indagine o causa": "possibili multe e incertezza. Per aziende cosi' grandi il calo spesso e' piccolo, a meno che non rischino di dover cambiare il modo in cui guadagnano.",
    "Richiamo, incidente o attacco": "costi e danno d'immagine: di solito un calo breve, piu' serio se tocca il prodotto principale o i dati dei clienti.",
    "Cambio ai vertici": "se il capo va via all'improvviso il prezzo spesso scende. Se arriva qualcuno di stimato puo' salire molto in un giorno.",
}
PROPRI = {
    ("NVDA", "Divieti, dazi o limiti"): "Nvidia rischia di vendere meno chip, soprattutto in Cina: di solito pesa. Se un limite viene tolto, l'effetto e' il contrario.",
    ("ASML", "Divieti, dazi o limiti"): "ASML rischia di vendere meno macchine in Cina, che e' uno dei suoi mercati piu' grandi: di solito pesa.",
    ("TSM", "Divieti, dazi o limiti"): "TSMC produce i chip per quasi tutti: dazi o divieti possono far salire i costi o fermare ordini. Di solito pesa.",
    ("AAPL", "Divieti, dazi o limiti"): "Apple produce quasi tutto in Asia: dazi piu' alti vogliono dire meno guadagno o iPhone piu' cari. Di solito pesa.",
    ("LLY", "Approvazione"): "un farmaco approvato puo' portare miliardi di vendite: di solito aiuta, soprattutto se e' per il peso o il diabete.",
    ("TSLA", "Indagine o causa"): "Tesla rischia richiami o limiti alla guida automatica, su cui si basa gran parte del suo prezzo: puo' pesare.",
}
CR = {
    "Fondi quotati (ETF)": "se nei fondi entrano soldi, di solito il prezzo sale; se escono, scende.",
    "Attacco o furto": "paura e vendite: di solito un calo veloce, piu' forte per la crypto colpita.",
    "Leggi e autorita'": "regole favorevoli di solito aiutano, divieti e cause pesano. Se la decisione era attesa, spesso il prezzo si e' gia' mosso.",
    "Grandi acquisti o riserve": "qualcuno di grosso compra o mette da parte: meno monete in vendita, quindi in teoria buono per il prezzo.",
    "Accordo o uso nuovo": "piu' persone o aziende la usano: buono in teoria, ma da solo di solito muove poco il prezzo.",
    "Vendite o stop agli acquisti": "manca un compratore importante o qualcuno vende: di solito pesa sul prezzo.",
}
MA = {
    "Produzione ferma o ridotta": "arriva meno merce sul mercato: di solito il prezzo sale, finche' la produzione non riparte. Se e' la domanda di una fabbrica a fermarsi, vale il contrario.",
    "Divieti, dazi o quote": "se la merce non puo' uscire da un Paese, altrove ne manca e il prezzo sale; dove resta bloccata scende.",
    "Meteo e raccolti": "tempo brutto o malattie vogliono dire raccolto piu' piccolo e prezzo piu' alto; un buon raccolto il contrario.",
    "Domanda e offerta": "se manca merce il prezzo tende a salire, se le scorte crescono tende a scendere.",
    "Contratto o accordo": "chi compra grandi quantita' sostiene il prezzo; un accordo che porta nuova merce lo abbassa.",
}
GAS_METEO = "col freddo si consuma piu' gas e il prezzo di solito sale; col caldo mite scende. In piena estate anche i condizionatori lo fanno salire."
UFF = {
    "1.01": "ha firmato qualcosa di importante. Nei 59 casi grandi dal 2010 il titolo e' salito quel giorno 6 volte su 10 (di solito +1%), poi la settimana dopo e' andato come sempre.",
    "1.02": "un accordo importante finisce prima: puo' voler dire meno entrate o meno debiti, bisogna leggere quale.",
    "1.03": "e' la notizia peggiore per chi ha azioni: di solito il prezzo crolla.",
    "1.05": "i clienti possono perdere fiducia e arrivano costi: di solito un calo, spesso breve per aziende cosi' grandi.",
    "2.01": "un acquisto o una vendita e' chiuso: di solito il prezzo si muove poco, perche' era gia' noto.",
    "2.02": "sono usciti i conti: il prezzo puo' muoversi molto. Conta se sono meglio o peggio delle attese, e le previsioni per i prossimi mesi.",
    "2.05": "taglia costi e posti: a volte il prezzo sale per i risparmi, ma puo' essere segno di vendite deboli.",
    "2.06": "qualcosa che possiede vale meno del previsto: di solito pesa.",
    "4.02": "i vecchi conti erano sbagliati: e' un segnale serio, di solito il prezzo scende.",
    "5.02": "cambia una persona ai vertici: conta solo se e' il capo o il responsabile dei conti; per un consigliere di solito non succede niente.",
}


def significato(n):
    """n: notizia di notizie.py"""
    if n["fonte"] == "SEC":
        return UFF[min(n["voci"], key=lambda v: ("1.03", "4.02", "1.05", "2.06", "2.02", "1.01", "2.05", "1.02", "2.01", "5.02").index(v))]
    if n["t"] == "UNG" and n["tipo"] == "Meteo e raccolti":
        return GAS_METEO
    g = CR if n["t"].endswith("-USD") else MA if n["t"] in ("SLV", "CPER", "WEAT", "COCO.L", "UNG") else AZ
    return PROPRI.get((n["t"], n["tipo"])) or g[n["tipo"]]
