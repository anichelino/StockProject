"""Avvisi Telegram sui cali 'da panico'. Gira su GitHub Actions dopo ogni giro di "Run Stock App".

  python panico/avvisi.py            controllo normale
  python panico/avvisi.py prova      manda solo un messaggio di prova
  python panico/avvisi.py secco      controlla e stampa, senza inviare

Regole in ore: valutate a ogni ora chiusa. Regole in giorni: valutate dopo la chiusura di New York (22:00 italiane),
perche' cosi' sono state verificate. Dopo il controllo, una volta per ogni ora chiusa, aggiunge i prezzi nuovi all'archivio e ricalcola le probabilita'.
"""
import json, os, pathlib, sys, time
import pandas as pd, requests, yfinance as yf
sys.path.insert(0, str(pathlib.Path(__file__).parent))
import impara as I
import motore as M
from titoli import AZIONI, CATEGORIA, CLASSE, E_CRYPTO, MATERIE, NOME, TUTTI, riferimento

QUI = pathlib.Path(__file__).parent
ARCHIVIO = pathlib.Path(os.getenv("PANICO_ARCHIVIO", "archivio"))
STATO = ARCHIVIO / "stato.json"
_m = ARCHIVIO / "modello.json"
MODELLO = json.loads(_m.read_text()) if _m.exists() else {}
if MODELLO.get("v") != I.VERSIONE:
    MODELLO = json.loads((QUI / "modello.json").read_text())
    _aggiornato = False
else:
    _aggiornato = True
# Risultato della prova anno per anno 2014-2026 (cammina.py): quanti avvisi hanno poi recuperato meta' del calo
PROVA = {"azioni": "avvisi cosi' sono riusciti 68 volte su 100 (momento qualunque 61); nel crollo del 2020 solo 32.",
         "crypto": "avvisi cosi' sono riusciti 63 volte su 100 (momento qualunque 46).",
         "materie": "avvisi cosi' sono riusciti 73 volte su 100, ma un momento qualunque 70: il vantaggio e' minimo."}
ATTIVE = {(r["t"], r["regola"], r["X"]): r for r in MODELLO["regole"] if r["attiva"]}
COL = ["Open", "High", "Low", "Close", "Volume"]
NY, ROMA = "America/New_York", "Europe/Rome"
RITARDO = {"1h": pd.Timedelta(hours=3), "1d": pd.Timedelta(hours=14)}    # oltre, l'avviso e' vecchio e non parte


def chiusura(ts, tf, crypto):
    """Istante UTC in cui la barra si chiude."""
    if tf == "1d":
        return (pd.Timestamp(ts).tz_localize(None).normalize() + pd.Timedelta(hours=16)).tz_localize(NY).tz_convert("UTC")
    ts = pd.Timestamp(ts)
    fine = ts + pd.Timedelta(hours=1)
    if not crypto:
        l = ts.tz_convert(NY)
        fine = min(fine, l.normalize() + pd.Timedelta(hours=16))
    return fine.tz_convert("UTC")


def scarica(ora):
    """{(ticker, passo): tabella} con le sole barre gia' chiuse."""
    out = {}
    az = [t for t, *_ in AZIONI + MATERIE] + ["SPY"]
    for tf, per, tick in (("1d", "2y", az + ["^GSPC"] + sorted(E_CRYPTO)), ("1h", "60d", az)):
        df = yf.download(tick, period=per, interval=tf, group_by="ticker", auto_adjust=False, progress=False, threads=True)
        for t in tick:
            d = df[t][COL].dropna(subset=["Close"]) if t in df.columns.get_level_values(0) else pd.DataFrame()
            for _ in range(2):          # Yahoo a volte salta un titolo: riprova
                if len(d):
                    break
                time.sleep(2)
                try:
                    d = yf.Ticker(t).history(period=per, interval=tf, auto_adjust=False)[COL].dropna(subset=["Close"])
                    if tf == "1d" and d.index.tz is not None:      # qui Yahoo aggiunge il fuso, sopra no
                        d.index = d.index.tz_localize(None).normalize()
                except Exception as x:
                    print(f"{t} {tf}: {type(x).__name__}")
            if len(d):
                out[t, tf] = d
            else:
                print(f"nessun dato {tf} per {t}")
    for t in sorted(E_CRYPTO):
        r = requests.get("https://data-api.binance.vision/api/v3/klines", timeout=20,
                         params=dict(symbol=t.replace("-USD", "USDT"), interval="1h", limit=1000))
        if not r.ok:
            print(f"Binance {t}: errore {r.status_code}")
            continue
        d = pd.DataFrame([x[:6] for x in r.json()], columns=["t"] + COL).astype(float)
        d.index = pd.to_datetime(d.pop("t"), unit="ms", utc=True)
        out[t, "1h"] = d
    aperture = {}       # prima barra di oggi: serve per il salto della notte
    oggi = ora.tz_convert(NY).normalize()
    for t, *_ in AZIONI + MATERIE:
        d = out.get((t, "1h"))
        if d is not None:
            d = d[d.index.tz_convert(NY) >= oggi + pd.Timedelta(hours=9, minutes=30)]
            if len(d) and d.index[0].tz_convert(NY) < oggi + pd.Timedelta(hours=10):
                aperture[t] = float(d.Open.iloc[0])
    chiuse = {}
    for (t, tf), d in out.items():      # solo le ultime barre possono essere ancora aperte
        while len(d) and chiusura(d.index[-1], tf, t in E_CRYPTO) > ora:
            d = d.iloc[:-1]
        if len(d):
            chiuse[t, tf] = d
    return chiuse, aperture


def date_utili(t):
    try:
        return yf.Ticker(t).get_earnings_dates(limit=12).index
    except Exception as x:
        print(f"trimestrali {t} non disponibili: {type(x).__name__}")
        return None


def controlla(dati, ora, utili=date_utili):
    """Cali scattati sull'ultima barra chiusa, uno per titolo (il piu' favorevole)."""
    trovati = []
    for t, *_ in TUTTI:
        cr = t in E_CRYPTO
        migliori = []
        for tf, regole in (M.REGOLE_CRYPTO if cr else M.REGOLE_AZIONI).items():
            d = dati.get((t, tf))
            if d is None or (t, "1d") not in dati or ora - chiusura(d.index[-1], tf, cr) > RITARDO[tf]:
                continue
            for cod, nome, W, H, dopo, soglie in regole:
                for X in soglie:
                    m = ATTIVE.get((t, cod, X))
                    if not m:
                        continue
                    ev = M.eventi(d, W, X, H)
                    if ev and ev[-1]["i"] == len(d) - 1:
                        migliori.append(dict(ev[-1], t=t, tf=tf, regola=cod, X=X, nome=nome, dopo=dopo, m=m))
        if not migliori:
            continue
        rif = riferimento(t)
        u = utili(t) if CLASSE[t] == "azioni" else None
        buoni = []
        for e in migliori:
            r = dati.get((rif, e["tf"]))
            f = M.Contesto(dati[t, "1d"], None if r is None else r.Close, u).valuta(e["inizio"], e["scatto"], e["calo"], e["tf"] == "1h")
            if M.panico(f, CLASSE[t]):
                buoni.append(dict(e, f=f))
        if buoni:
            trovati.append(max(buoni, key=lambda e: e["m"]["p50"] - e["m"]["norm50"]))
    return trovati


def durata(barre, tf, cr):
    if barre is None:
        return "?"
    if tf == "1h":
        return f"{barre:.0f} ore" + ("" if cr else " di borsa")
    return f"{barre:.0f} giorni" + ("" if cr else " di borsa")


def soldi(x):
    return f"{x:,.2f}".replace(",", " ").replace(".", ",") + " $"


def testo(e):
    cr, m = e["t"] in E_CRYPTO, e["m"]
    q = lambda ts: chiusura(ts, e["tf"], cr).tz_convert(ROMA).strftime("%d/%m %H:%M")
    meta = (e["p_scatto"] + e["p_inizio"]) / 2
    if cr:
        perche = "La maggior parte delle volte, dopo un crollo cosi', si e' ripreso almeno per meta'."
    elif CLASSE[e["t"]] == "materie":
        perche = f"Fondo {e['t']}, che segue il prezzo. La maggior parte delle volte si e' ripreso almeno per meta'."
    else:
        perche = "Scende anche il mercato" + (" e non ci sono trimestrali di mezzo: sembra panico generale."
                 if e["f"]["senza_utili"] else ", ma non sono riuscito a controllare se c'e' una trimestrale: verificalo.")
    righe = [f"\U0001F7E1 POSSIBILE PANICO - {NOME[e['t']]} ({CATEGORIA[e['t']]})",
             f"Calo {e['calo']:.1f}% entro {e['nome']}: da {soldi(e['p_inizio'])} a {soldi(e['p_scatto'])}",
             f"Dal {q(e['inizio'])} al {q(e['scatto'])} (ora italiana)", perche, "",
             f"Cali simili (almeno {e['X']}%) {'dal 2017' if cr else 'negli ultimi 15 anni'}, entro {e['dopo']}:",
             f"- meta' del calo recuperata in {m['ok50_15']} casi su {m['n15']}, tutto in {m['ok100_15']}"]
    if m["n"] > m["n15"]:
        righe.append(f"- in tutto lo storico: {m['ok50']} su {m['n']}")
    righe += [f"- stima {m['p50'] * 100:.0f}%, contro {m['norm50'] * 100:.0f}% in un momento qualunque",
              f"- tempo tipico per meta' recupero: {durata(m['barre50'], e['tf'], cr)}"]
    if m.get("curva"):
        righe.append("- meta' recuperata: " + ", ".join(f"dopo {h}h {p * 100:.0f}%" for h, p in m["curva"] if h <= 24))
    if m.get("salite"):
        righe += ["", "Quante volte il prezzo era piu' in alto di adesso (tra parentesi, di solito):"]
        righe += [f"- dopo {n}: {p * 100:.0f}% ({q * 100:.0f}%)" for n, p, q in m["salite"]] + [""]
    righe += [f"- prima di risalire e' sceso ancora del {abs(m['peggio_med']):.1f}% (tipico), {abs(m['peggio']):.0f}% nel caso peggiore",
              f"Meta' recupero = {soldi(meta)}", "",
              "Attenzione: nelle prove anno per anno " + PROVA[CLASSE[e["t"]]],
              "Statistica sul passato, non un consiglio di acquisto."]
    return "\n".join(righe)


CHIUSA = {
    "crypto_su": "Di solito la salita e' continuata nella settimana dopo.",
    "crypto_giu": "Nella settimana dopo e' risalita un po' piu' spesso del solito.",
    "azioni_giu_utili": "ATTENZIONE: c'e' di mezzo la trimestrale. Non e' panico: in passato spesso ha continuato a scendere.",
    "azioni_giu5": "Nessuna trimestrale: in passato nel mese dopo e' risalita piu' spesso del solito.",
    "azioni_su_utili": "Salita dopo la trimestrale: negli anni recenti il vantaggio e' sparito.",
    "azioni_su": "Salita senza trimestrale: vantaggio piccolo e poco sicuro.",
    "materie_su": "ATTENZIONE: dopo salti cosi' le materie prime piu' spesso sono scese.",
}


def notte(dati, aperture, ora, stato, utili=date_utili):
    """Forti rialzi e cali della notte. Crypto: alle 8 italiane. Azioni e materie prime: all'apertura di New York."""
    out = []
    rm = ora.tz_convert(ROMA)
    otto = rm.normalize() + pd.Timedelta(hours=8)
    ny = ora.tz_convert(NY)
    for t, *_ in TUTTI:
        cl = CLASSE[t]
        if cl == "crypto":
            d = dati.get((t, "1h"))
            if d is None or not otto <= rm < otto + pd.Timedelta(hours=3):
                continue
            c = d.Close.copy()
            c.index = c.index + pd.Timedelta(hours=1)
            sera = (otto.tz_localize(None).normalize() - pd.Timedelta(hours=2)).tz_localize(ROMA)
            if otto.tz_convert("UTC") not in c.index or sera.tz_convert("UTC") not in c.index:
                continue
            a, b, giorno_ = float(c.loc[sera.tz_convert("UTC")]), float(c.loc[otto.tz_convert("UTC")]), rm.date()
        else:
            d = dati.get((t, "1d"))
            apre = ny.normalize() + pd.Timedelta(hours=9, minutes=30)
            if d is None or t not in aperture or not apre <= ny < apre + pd.Timedelta(hours=3):
                continue
            ieri = d[d.index < ny.tz_localize(None).normalize()]
            a, b, giorno_ = float(ieri.Close.iloc[-1]), aperture[t], ny.date()
        k = f"notte|{t}|{giorno_}"
        salto = (b / a - 1) * 100
        if k in stato or abs(salto) < 5:
            continue
        if cl != "crypto" and abs(salto) > 40:
            print(f"{t}: salto {salto:.0f}% sospetto (frazionamento?), non avviso")
            continue
        u = None
        if cl == "azioni":
            u = utili(t)
            u = None if u is None else I.con_utili(giorno_, {M.giorno(x) for x in u})
        r = I.regola_notte(cl, salto, u)
        if r:
            out.append(dict(t=t, k=k, salto=salto, da=a, a=b, regola=r, utili=u, cl=cl))
    return out


def testo_notte(n):
    righe = ["\U0001F319 NOTTE - movimenti forti"]
    for r in dict.fromkeys(x["regola"] for x in n):
        g, m = [x for x in n if x["regola"] == r], MODELLO["notte"][r]
        righe.append("")
        for x in g:
            righe.append(f"{NOME[x['t']]}: {x['salto']:+.1f}%, da {soldi(x['da'])} a {soldi(x['a'])}")
        righe.append("Dalle 22:00 alle 8:00 italiane." if g[0]["cl"] == "crypto" else "Dalla chiusura all'apertura di New York.")
        righe.append(CHIUSA[r])
        if g[0]["cl"] == "azioni" and any(x["utili"] is None for x in g):
            righe.append("Non sono riuscito a controllare le trimestrali: verificale.")
        righe.append(f"Su {m['n']} notti simili il prezzo era piu' in alto (tra parentesi, di solito):")
        righe += [f"- {s}: {p * 100:.0f}% ({q * 100:.0f}%)" for s, p, q in m["esiti"]]
    return "\n".join(righe + ["", "Statistica sul passato, non un consiglio di acquisto."])


def invia(txt):
    tok, chat = (os.getenv(k, "").strip() for k in ("TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"))
    if not (tok and chat):
        sys.exit("Mancano TELEGRAM_BOT_TOKEN o TELEGRAM_CHAT_ID.")
    try:
        r = requests.post(f"https://api.telegram.org/bot{tok}/sendMessage", json=dict(chat_id=chat, text=txt), timeout=20)
    except requests.RequestException as x:      # mai stampare l'indirizzo: contiene il token
        sys.exit(f"Telegram non raggiungibile ({type(x).__name__}).")
    if r.status_code != 200:
        sys.exit(f"Telegram ha rifiutato il messaggio ({r.status_code}).")


def saluto():
    invia(f"✅ Avvisi 'panico' collegati: seguo {len(TUTTI)} titoli ({len(AZIONI)} azioni, {len(E_CRYPTO)} crypto e {len(MATERIE)} materie prime) e imparo dai prezzi nuovi a ogni ora.\n"
          "Scrivo solo quando un calo somiglia a quelli che in passato sono rientrati spesso: controllo ogni 15 minuti, in media circa 4 avvisi a settimana.")


def main(modo):
    if modo == "prova":
        saluto()
        return
    ora = pd.Timestamp.now("UTC")
    stato = json.loads(STATO.read_text()) if STATO.exists() else {}
    dati, aperture = scarica(ora)
    print(f"Serie scaricate: {len(dati)} su {2 * len(TUTTI) + 3}. Regole attive: {len(ATTIVE)}.")
    if len(dati) < len(TUTTI):
        sys.exit("Troppi dati mancanti: controllo non affidabile.")
    if modo != "secco" and "_collegato" not in stato:      # solo la prima volta
        saluto()
        stato["_collegato"] = ora.isoformat()
        STATO.parent.mkdir(exist_ok=True)
        STATO.write_text(json.dumps(stato))
    for e in controlla(dati, ora):
        k = f"{e['t']}|{chiusura(e['scatto'], e['tf'], e['t'] in E_CRYPTO):%Y-%m-%dT%H:%M}|{e['tf']}"
        if k in stato:
            continue
        if modo == "secco":
            print(testo(e), "\n")
            continue
        invia(testo(e))
        print("inviato:", k)
        stato[k] = ora.isoformat()
        STATO.parent.mkdir(exist_ok=True)
        STATO.write_text(json.dumps(stato))      # subito: se il prossimo invio fallisce non si ripete questo
    n = notte(dati, aperture, ora, stato)
    if n:
        txt = testo_notte(n)
        if modo == "secco":
            print(txt)
        else:
            invia(txt)
            print("inviata la notte:", [x["t"] for x in n])
            for x in n:
                stato[x["k"]] = ora.isoformat()
            STATO.write_text(json.dumps(stato))
    if modo != "secco":
        STATO.parent.mkdir(exist_ok=True)
        vecchi = (ora - pd.Timedelta(days=5)).isoformat()
        STATO.write_text(json.dumps({k: v for k, v in stato.items() if v > vecchi or k.startswith('_')}))
    impara(dati, ora)


def impara(dati, ora):
    """Una volta per ogni ora chiusa: archivio + ricalcolo. Gli avvisi sono gia' partiti, quindi un errore qui non li blocca."""
    if not any(ARCHIVIO.glob("*_1h.csv.gz")):
        print("Archivio assente: niente apprendimento in questo giro.")
        return
    if MODELLO["creato"][:13] == ora.strftime("%Y-%m-%dT%H") and _aggiornato:
        print("Ora gia' imparata.")
        return
    u = {}
    if ora.hour == 6:       # date delle trimestrali: basta una volta al giorno
        u = {t: d for t, *_ in AZIONI if (d := date_utili(t)) is not None and len(d)}
    m = I.aggiorna(ARCHIVIO, dati, u, ora)
    print(f"Modello ricalcolato: {sum(r['attiva'] for r in m['regole'])} regole attive, {sum(r['n'] for r in m['regole'])} casi.")
    if os.getenv("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a") as f:
            f.write("imparato=1\n" + ("copia=1\n" if ora.hour == 3 else ""))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "")
