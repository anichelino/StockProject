"""Avvisi Telegram sui cali 'da panico'. Gira su GitHub Actions dopo ogni giro di "Run Stock App".

  python panico/avvisi.py            controllo normale
  python panico/avvisi.py prova      manda solo un messaggio di prova
  python panico/avvisi.py secco      controlla e stampa, senza inviare

Regole in ore: valutate a ogni ora chiusa. Regole in giorni: valutate dopo la chiusura di New York (22:00 italiane),
perche' cosi' sono state verificate. Dopo il controllo, una volta per ogni ora chiusa, aggiunge i prezzi nuovi all'archivio e ricalcola le probabilita'.
"""
import html, json, os, pathlib, sys, time
import pandas as pd, requests, yfinance as yf
sys.path.insert(0, str(pathlib.Path(__file__).parent))
import impara as I
import lampo as LA
import lunghi as LU
import notizie as NO
import politica as PO
import bolle as BO
import spiega
import scatti as SC
import sedute as SE
import motore as M
import tempi as T
import veloce as V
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
        if cl != "crypto" and f"rimb|{t}|{ieri.index[-1].date()}|5" in stato:      # gia' segnalata nella notte
            continue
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


RIMB = json.loads((QUI / "rimbalzo.json").read_text())      # numeri di partenza; quelli rifatti ogni giorno stanno in archivio/risalite.json
RISALITE = ARCHIVIO / "risalite.json"
if RISALITE.exists():
    RIMB["fasce"] = json.loads(RISALITE.read_text())
URL_RISALITE = "https://raw.githubusercontent.com/anichelino/StockProject/panico-storico/dashboard/risalite.json"


def risalite_nuove():
    """Numeri ricalcolati stanotte da giornaliero.py. Se manca qualcosa restano quelli di prima."""
    try:
        r = requests.get(URL_RISALITE, timeout=20)
        r.raise_for_status()
        f = r.json()["fasce"]
        if all(f[k]["n"] >= RIMB["fasce"][k]["n"] * 0.97 and len(f[k]["esiti"]) == 3 for k in ("3", "5")):
            RISALITE.write_text(json.dumps(f))
            print("numeri delle risalite notturne aggiornati")
    except Exception as x:
        print(f"numeri delle risalite notturne non aggiornati: {type(x).__name__}: {x}")


TEMPI, SCATTI, LAMPO = ARCHIVIO / "tempi_segnali.json", ARCHIVIO / "scatti_segnali.json", ARCHIVIO / "lampo_segnali.json"
URL_TEMPI = URL_RISALITE.replace("risalite.json", "tempi.json")


LUNGHI = ARCHIVIO / "lunghi_numeri.json"


def tempi_nuovi():
    """Segnali e tempi ricalcolati stanotte da giornaliero.py. Se manca qualcosa restano quelli di prima."""
    try:
        r = requests.get(URL_TEMPI, timeout=20)
        r.raise_for_status()
        d = {k: r.json()[k] for k in ("prova", "segnali")}
        if len(d["segnali"]) >= 40 and sum(map(len, d["segnali"].values())) >= 15:
            TEMPI.write_text(json.dumps(d))
            print("tempi di risalita aggiornati")
        r = requests.get(URL_TEMPI.replace("tempi.json", "scatti.json"), timeout=20)
        r.raise_for_status()
        d = dict(prova=r.json()["prova"], segnali={t: x["s"] for t, x in r.json()["titoli"].items()}, simili={t: x["simili"] for t, x in r.json()["titoli"].items()})
        if sum(1 for x in d["segnali"].values() if x) >= 40:
            SCATTI.write_text(json.dumps(d))
            print("segnali delle risalite improvvise aggiornati")
        r = requests.get(URL_TEMPI.replace("tempi.json", "lampo.json"), timeout=20)
        r.raise_for_status()
        d = dict(regole={k: {a: b for a, b in x.items() if a != "casi"} for k, x in r.json()["regole"].items()})
        r = requests.get(URL_TEMPI.replace("tempi.json", "lunghi.json"), timeout=20)
        r.raise_for_status()
        if r.json()["soglie"] == LU.SOGLIE:
            LUNGHI.write_text(r.text)
            print("crolli lunghi aggiornati")
        if set(d["regole"]) == set(LA.REGOLE):
            LAMPO.write_text(json.dumps(d))
            print("risalite lampo aggiornate")
    except Exception as x:
        print(f"tempi di risalita non aggiornati: {type(x).__name__}: {x}")


_borsa = {}


def scarica_borsa(oggi):
    """Le 32 azioni e l'S&P 500, una volta sola per giro."""
    if oggi not in _borsa:
        _borsa[oggi] = SE.scarica(RIMB["azioni"], oggi)
    return _borsa[oggi]
NOMI_USA = {"TSLA": "Tesla", "BRK-B": "Berkshire Hathaway", "LLY": "Eli Lilly", "UNH": "UnitedHealth", "NFLX": "Netflix", "LMT": "Lockheed Martin",
            "UPS": "UPS", "VZ": "Verizon", "NEE": "NextEra Energy", "UBER": "Uber", "PLTR": "Palantir", "COIN": "Coinbase", "MRNA": "Moderna",
            "SAP": "SAP", "HSBC": "HSBC", "RHHBY": "Roche"}
GIU, SU, SOTTO = 3, (5, 3), 20      # giornata almeno -3%, poi notte almeno +3% (o +5%), almeno 20% sotto il massimo di 52 settimane


def seduta_finita(ora):
    """Giorno dell'ultima seduta se la borsa di New York e' negli scambi serali (16-20) o mattutini (4-9:30), altrimenti None."""
    ny = ora.tz_convert(NY)
    h = ny.hour + ny.minute / 60
    if ny.weekday() > 4 or not (16 <= h < 20.5 or 4 <= h < 9.5):
        return None
    return ny.tz_localize(None).normalize() if h >= 16 else "prima"


def scarica_notte(ora):
    if seduta_finita(ora) is None:
        return None
    tick = RIMB["azioni"]
    f = lambda **k: yf.download(tick, group_by="ticker", auto_adjust=False, progress=False, threads=True, **k)
    g, m = f(period="2y", interval="1d"), f(period="5d", interval="15m", prepost=True)
    out = {}
    for t in tick:
        try:
            out[t] = (g[t][["Open", "Close"]].dropna(), m[t].Close.dropna())
        except KeyError:
            print(f"nessun dato notturno per {t}")
    return out


def rimbalzi(dn, ora, stato, utili=date_utili):
    """Azioni con una brutta giornata, gia' lontane dal massimo, che risalgono forte a borsa chiusa."""
    out, sed = [], seduta_finita(ora)
    oggi = ora.tz_convert(NY).tz_localize(None).normalize()
    for t, (d, m) in (dn or {}).items():
        if sed is None:
            break
        d = d[d.index < oggi] if isinstance(sed, str) else d[d.index <= sed]
        if len(d) < 120 or (not isinstance(sed, str) and d.index[-1] != sed) or oggi - d.index[-1] > pd.Timedelta(days=5):
            continue
        g, c = d.index[-1], float(d.Close.iloc[-1])
        fine = (g + pd.Timedelta(hours=16)).tz_localize(NY)
        m = m[(m.index >= fine) & (m.index <= ora)]
        # due barre di fila: a borsa chiusa un singolo prezzo puo' essere sbagliato
        if len(m) < 2 or ora - m.index[-1] > pd.Timedelta(minutes=50):
            continue
        giornata = min(c / float(d.Open.iloc[-1]), c / float(d.Close.iloc[-2])) * 100 - 100
        massimo = float(d.Close.tail(252).max())
        sotto, p = (c / massimo - 1) * 100, float(m.iloc[-1])
        su = (float(m.iloc[-2:].min()) / c - 1) * 100
        if giornata > -GIU or sotto > -SOTTO or su < min(SU) or su > 60:
            continue
        fascia = next(x for x in SU if su >= x)
        k = f"rimb|{t}|{g.date()}|"
        if any(k + str(x) in stato for x in SU if x >= fascia):
            continue
        u = utili(t)
        mattina = g + pd.offsets.BDay(1)
        out.append(dict(t=t, k=k + str(fascia), giorno=g, giornata=giornata, sotto=sotto, chiusura=c, prezzo=p, su=(p / c - 1) * 100,
                        fascia=str(fascia), quando=m.index[-1] + pd.Timedelta(minutes=15),
                        utili=None if u is None else I.con_utili(mattina, {M.giorno(x) for x in u})))
    return out


def testo_rimbalzi(n):
    righe = ["\U0001F319 RISALITA NOTTURNA dopo una brutta giornata"]
    for f in sorted({x["fascia"] for x in n}, reverse=True):
        for x in [x for x in n if x["fascia"] == f]:
            righe += ["", f"{NOME.get(x['t']) or NOMI_USA.get(x['t'], x['t'])}: {x['su']:+.1f}% a borsa chiusa, da {soldi(x['chiusura'])} a {soldi(x['prezzo'])}",
                      f"Giornata del {x['giorno']:%d/%m}: {x['giornata']:.1f}%. Alla chiusura era {-x['sotto']:.0f}% sotto il massimo dell'ultimo anno.",
                      f"Prezzo delle {min(x['quando'], pd.Timestamp.now('UTC')).tz_convert(ROMA):%H:%M} italiane."]
            if x["utili"]:
                righe.append("ATTENZIONE: c'e' di mezzo la trimestrale, la reazione puo' ancora girarsi.")
            elif x["utili"] is None:
                righe.append("Non sono riuscito a controllare la trimestrale: verificala.")
        s = RIMB["fasce"][f]
        righe += ["", f"Su {s['n']} casi simili ({'almeno +5%' if f == '5' else 'fra +3% e +5%'} all'apertura) il prezzo era poi piu' in alto (tra parentesi, di solito):"]
        righe += [f"- {a}: {p * 100:.0f}% ({q * 100:.0f}%)" for a, p, q in s["esiti"]]
        righe.append("Il vantaggio della sera stessa c'e' solo dal 2017 in poi: non e' sicuro." if f == "5" else "Quasi come al solito: da sola, questa risalita dice poco.")
    return "\n".join(righe + ["", "A borsa chiusa gli scambi sono pochi: all'apertura il prezzo puo' essere diverso.", "Statistica sul passato, non un consiglio di acquisto."])


_quarti = {}        # crypto a 15 minuti, gia' scaricate per i rimbalzi veloci


def scarica_lampo(ora, dati):
    """Barre di oggi, massimo dell'ultimo anno dei titoli importanti e chiusure dell'S&P 500. Azioni e argento solo a borsa aperta e fino a mezz'ora dopo la chiusura."""
    out, ny = {"1d": {}, "1h": {}, "15m": dict(_quarti)}, ora.tz_convert(NY)
    mx = {t: float(dati[t, "1d"].High.iloc[-365:].max()) for t in E_CRYPTO if (t, "1d") in dati}
    lo = ora.tz_convert("Europe/London")
    if lo.weekday() < 5 and 16.35 <= lo.hour + lo.minute / 60 < 19:      # cacao: a Londra si chiude alle 16:30
        d = yf.Ticker(LA.LONDRA).history(period="2y", interval="1d", auto_adjust=False)[COL[:4]].dropna()
        d.index = d.index.tz_localize(None).normalize()
        if len(d) > 200:
            mx[LA.LONDRA] = float(d[d.index.date < lo.date()].Close.iloc[-251:].max())
            if d.index[-1].date() == lo.date():
                out["1d"][LA.LONDRA] = d
    h, oggi = ny.hour + ny.minute / 60, ny.date()
    if ny.weekday() > 4 or not 9.75 <= h < 16.6:
        return out, mx, {}
    titoli, sp = [t for t, g in LA.GRUPPI.items() if g != "crypto" and t != LA.LONDRA], {}
    for tf, k in (("1d", dict(period="2y", interval="1d")), ("1h", dict(period="10d", interval="1h"))):
        S5 = "^GSPC" if tf == "1d" else "SPY"
        tick = titoli + [S5]
        x, z = yf.download(tick, group_by="ticker", auto_adjust=False, progress=False, threads=True, **k), {}
        for _ in range(3):          # Yahoo a volte salta qualche titolo: si richiedono solo quelli
            z.update({t: d for t in tick if t not in z and t in x.columns.get_level_values(0) and len(d := x[t][COL[:4]].dropna())})
            if len(z) == len(tick):
                break
            time.sleep(1)
            x = yf.download([t for t in tick if t not in z], group_by="ticker", auto_adjust=False, progress=False, threads=True, **k)
        if S5 in z:
            sp[tf] = z.pop(S5).Close
        else:
            print("::warning::S&P 500 non scaricato: avvisi senza il confronto con il mercato")
        for t, d in z.items():
            if tf == "1d":
                ieri = d[d.index.date < oggi]
                if len(ieri) > 200:
                    mx[t] = float(ieri.Close.iloc[-251:].max())
                # il calo di un giorno si guarda negli ultimi minuti, quando il prezzo e' quasi quello di chiusura
                if h >= 15.4 and d.index[-1].date() == oggi:
                    out[tf][t] = d
            else:
                l = d.index.tz_convert(NY)
                d = d[(l.hour * 60 + l.minute >= 570) & (l.hour < 16)]
                if len(d) and d.index[-1].tz_convert(NY).date() == oggi:        # altrimenti e' festivo
                    out[tf][t] = d
    return out, mx, sp


def risalite_lampo(ora, stato, secco, dati):
    """Crolli veloci dei titoli piu' importanti, a ogni giro: di quanto e in quanto tempo risale di solito."""
    regole = json.loads((QUI / "lampo.json").read_text())["regole"]
    if LAMPO.exists() and set(z := json.loads(LAMPO.read_text())["regole"]) == set(regole):
        regole = z
    barre, mx, sp = scarica_lampo(ora, dati)
    n, chiavi = [], {}
    for c in LA.nuovi(barre, mx, ora, sp):
        # azioni: uno per titolo e per passo in una seduta. Crypto: uno ogni 24 ore
        cr = c["t"] in E_CRYPTO
        k = f"lampo|{c['t']}|" + ("c" if cr else f"{c['regola'][0]}|{ora.tz_convert(NY).date()}")
        if k in stato and (not cr or ora - pd.Timestamp(stato[k]) < pd.Timedelta(hours=24)):
            continue
        n.append(c)
        chiavi[k] = ora.isoformat()
    print(f"Crolli veloci: {', '.join(f'{len(d)} titoli a {LA.PASSO[tf]}' for tf, d in barre.items())}, {len(mx)} massimi, {len(n)} avvisi.")

    def utili(t):
        if LA.GRUPPI[t] in LA.MATERIE + ("crypto",):
            return False
        u = date_utili(t)
        return u is not None and I.con_utili(ora.tz_convert(NY).date(), {M.giorno(x) for x in u})
    for txt in LA.testi(n, regole, lambda t: LA.NUOVE.get(t) or NOME.get(t) or NOMI_USA.get(t, t), soldi, utili):
        print(txt) if secco else invia(txt)
    if n and not secco:
        stato.update(chiavi)
        ARCHIVIO.mkdir(exist_ok=True)
        STATO.write_text(json.dumps(stato))


nome_di = lambda t: LA.NUOVE.get(t) or NOME.get(t) or NOMI_USA.get(t, t)


def a_giorni(tick):
    """Due anni di barre a giorni, richiedendo i titoli che Yahoo salta."""
    out = {}
    for t in tick:
        for _ in range(3):
            d = yf.Ticker(t).history(period="2y", interval="1d", auto_adjust=False)
            if len(d):
                d.index = d.index.tz_localize(None).normalize()
                out[t] = d[COL[:4]].dropna()
                break
            time.sleep(1)
    return out


def sp_2mesi(dati, g):
    """% dell'S&P 500 sotto il massimo di 2 mesi, alla data g."""
    d = dati.get(("^GSPC", "1d"))
    if d is None or not len(c := d.Close.dropna()[:g]) or c.index[-1] != g:
        return None
    return -float(LU.cali(c, LU.FINESTRA[False])[0][-1])


def crolli_lunghi(ora, stato, secco, dati):
    """Una volta al giorno per gruppo: titoli che hanno perso in 2 mesi quanto capita solo ogni 2 anni circa."""
    titoli = (tutto := json.loads((LUNGHI if LUNGHI.exists() else QUI / "lunghi.json").read_text()))["titoli"]
    ieri, oggi, giri = ora.tz_localize(None).normalize() - pd.Timedelta(days=1), SE.seduta(ora), []
    if stato.get("_lunghi_crypto") != str(ieri.date()):
        b = {t: dati[t, "1d"][dati[t, "1d"].index <= ieri] for t in E_CRYPTO if (t, "1d") in dati}
        giri.append(("_lunghi_crypto", ieri, b, len(E_CRYPTO), ora.hour >= 12))
    if oggi is not None and stato.get("_lunghi_borsa") != str(oggi.date()):
        b = {**scarica_borsa(oggi)[0], **{t: dati[t, "1d"] for t, *_ in MATERIE if (t, "1d") in dati}, **a_giorni(LA.NUOVE)}
        giri.append(("_lunghi_borsa", oggi, b, len(LU.SOGLIE) - len(E_CRYPTO), ora.tz_convert(NY).hour >= 19))
    for chiave, g, b, attesi, ultimo in giri:
        b = {t: d for t, d in b.items() if t in LU.SOGLIE and len(d) and d.index[-1] == g}
        rialzi_estremi(ora, stato, secco, b, g)
        n = [c for c in LU.nuovi(b) if f"lungo|{c['t']}|{g.date()}" not in stato]
        print(f"Crolli lunghi ({chiave[8:]}, {g.date()}): {len(b)} titoli su {attesi}, {len(n)} avvisi.")
        for c, txt in zip(n, LU.testi(n, titoli, nome_di, soldi, tutto.get("mercato"), sp_2mesi(dati, g))):
            if secco:
                print(txt)
                continue
            invia(txt)
            stato[f"lungo|{c['t']}|{g.date()}"] = ora.isoformat()
            ARCHIVIO.mkdir(exist_ok=True)
            STATO.write_text(json.dumps(stato))
        if not secco and (len(b) == attesi or ultimo):
            stato[chiave] = str(g.date())
            ARCHIVIO.mkdir(exist_ok=True)
            STATO.write_text(json.dumps(stato))


def rialzi_estremi(ora, stato, secco, b, g):
    """Titoli saliti lontanissimo dal vecchio massimo, o che dopo una corsa cosi' iniziano a cedere."""
    try:
        n = [c for c in BO.nuovi(b) if f"bolla|{c['t']}|{g.date()}" not in stato]
        testi = BO.testi(n, nome_di, soldi)
    except Exception as x:
        print(f"::warning::rialzi estremi non controllati: {type(x).__name__}: {x}")
        return
    print(f"Rialzi estremi ({g.date()}): {len(b)} titoli, {len(n)} avvisi.")
    for c, txt in zip(n, testi):
        if secco:
            print(txt)
            continue
        invia(txt)
        stato[f"bolla|{c['t']}|{g.date()}"] = ora.isoformat()
        ARCHIVIO.mkdir(exist_ok=True)
        STATO.write_text(json.dumps(stato))


def prezzi_di(titoli):
    """{titolo: (prezzo, % da ieri, % dal massimo di un anno)}"""
    out = {}
    for t, d in a_giorni(titoli).items():
        if len(d) > 100:
            c = d.Close
            out[t] = (float(c.iloc[-1]), float(c.iloc[-1] / c.iloc[-2] - 1) * 100, float(c.iloc[-1] / c.iloc[-(365 if t in E_CRYPTO else 252):].max() - 1) * 100)
    return out


def avvisi_politica(ora, stato, secco):
    """Decisioni della politica USA (ogni mezz'ora) e operazioni in borsa dichiarate dai deputati (ogni ora)."""
    if ora.minute % 30 >= 15 and not secco:
        return
    f = ARCHIVIO / "politica.json"
    mem = json.loads(f.read_text()) if f.exists() else {"visti": [], "moduli": None}

    def salva():
        if not secco:
            ARCHIVIO.mkdir(exist_ok=True)
            f.write_text(json.dumps(mem, ensure_ascii=False))
            stato["politica"] = ora.isoformat()      # cambia lo stato: cosi' la cache viene salvata
            STATO.write_text(json.dumps(stato))
    n, male = PO.raccogli()
    print(f"::notice::Politica USA: {len(PO.FONTI) - len(male)} fonti su {len(PO.FONTI)}{' (mancano ' + ', '.join(male) + ')' if male else ''}, {len(n)} notizie utili.")
    n = PO.scegli(n, mem["visti"], ora)
    if n:
        salva()
        for txt, link in PO.testi(n, nome_di, prezzi_di({t for x in n for t in x["titoli"]}), soldi, spiega.traduci):
            print(txt, link, "\n") if secco else invia(txt, link)
    if ora.minute >= 15 and not secco:
        return
    m = []
    for anno in [ora.year] + ([ora.year - 1] if ora.month == 1 else []):
        try:
            m += PO.moduli(anno)
        except requests.HTTPError:          # a inizio gennaio l'elenco nuovo puo' non esserci ancora
            print(f"moduli dei deputati {anno}: elenco non disponibile")
    if not m:
        return
    recenti = [x for x in m if x["pub"] >= ora.tz_localize(None) - pd.Timedelta(days=30)]
    if mem["moduli"] is None:       # primo giro: niente arretrati, solo gli ultimi 3 giorni
        mem["moduli"] = [x["id"] for x in recenti if x["pub"] < ora.tz_localize(None).normalize() - pd.Timedelta(days=3)]
    nuovi, k = [x for x in recenti if x["id"] not in mem["moduli"]], 0
    for x in nuovi[:25]:
        try:
            o = PO.operazioni(x, LU.SOGLIE)
        except Exception as e:          # si riprova al giro dopo
            print(f"modulo {x['id']}: {type(e).__name__}")
            continue
        mem["moduli"].append(x["id"])
        salva()
        if o:
            k += 1
            txt = PO.testo_deputato(x, o, nome_di, prezzi_di({y["t"] for y in o}), soldi)
            print(txt, PO.pdf(x), "\n") if secco else invia(txt, PO.pdf(x))
    mem["moduli"] = [i for i in mem["moduli"] if i in {x["id"] for x in recenti}]
    print(f"::notice::Deputati: {len(nuovi)} moduli nuovi, {k} avvisi.")


def avvisi_notizie(ora, stato, secco):
    """Ogni mezz'ora circa: comunicati ufficiali SEC e fatti riportati dai giornali piu' affidabili."""
    if ora.minute % 30 >= 15 and not secco:
        return
    f = ARCHIVIO / "notizie.json"
    visti, (n, bene) = NO.leggi(f), NO.raccogli()
    print(f"::notice::Notizie: {bene['giornali']} ricerche su {len(NO.CERCA)}, SEC {bene['sec']} aziende su {len(NO.CIK)}, {len(n)} notizie in 2 giorni.")
    n = NO.scegli(n, visti, ora)
    if not n:
        return
    prezzi = prezzi_di({t for x in n for t in [x["t"]] + x["altri"]})
    for x in n:
        if x["fonte"] == "SEC":
            x["testo"] = NO.estratto(x)
    if not secco:       # prima di mandarle: se un invio fallisce, meglio perderne una che ripeterle tutte
        ARCHIVIO.mkdir(exist_ok=True)
        f.write_text(json.dumps(visti, ensure_ascii=False))
        stato["notizie"] = ora.isoformat()      # cambia lo stato: cosi' la cache viene salvata
        STATO.write_text(json.dumps(stato))
    for txt, link in NO.testi(n, nome_di, prezzi, soldi):
        print(txt, link, "\n") if secco else invia(txt, link)


def rimbalzi_veloci(ora, stato, secco):
    """Crolli di poche ore che in passato hanno quasi sempre dato un +3% entro poche ore."""
    stat = json.loads((QUI / "veloci.json").read_text())
    f = ARCHIVIO / "veloci.json"
    mem = V.leggi(f)
    prima = json.dumps(mem)
    barre, spy = V.scarica(sorted(E_CRYPTO), RIMB["azioni"], ora)
    _quarti.update({t: d for t, d in barre.items() if t in E_CRYPTO})
    V.segui(mem, barre, ora)
    n = V.nuovi(mem, barre, spy, ora)
    print(f"Rimbalzi veloci: {len(barre)} titoli controllati, {len(n)} avvisi, {len(mem['aperti'])} casi aperti, {len(mem['chiusi'])} chiusi.")
    for c in n:
        if c["t"] in LA.GRUPPI:     # per questi avvisa risalite_lampo, con soglie piu' severe; qui il caso si segue soltanto
            continue
        txt = V.testo(c, stat, mem, NOME.get(c["t"]) or NOMI_USA.get(c["t"], c["t"]), soldi)
        print(txt) if secco else invia(txt)
    if not secco and json.dumps(mem) != prima:
        ARCHIVIO.mkdir(exist_ok=True)
        f.write_text(json.dumps(mem))
        stato["_veloci"] = ora.isoformat()      # cambia lo stato: cosi' la cache viene salvata
        STATO.write_text(json.dumps(stato))


def rimbalzi_sedute(ora, stato, secco):
    """Una volta al giorno, dopo la chiusura: crolli dopo i quali spesso e' arrivato +3% in una seduta o +10% in una o piu' sedute."""
    oggi = SE.seduta(ora)
    if oggi is None or stato.get("_sedute") == str(oggi.date()):
        return
    barre, sp = scarica_borsa(oggi)
    if sp is None or len(barre) < 25:
        print(f"rimbalzi in sedute: dati di oggi non ancora pronti ({len(barre)} azioni)")
        return
    f = ARCHIVIO / "sedute.json"
    mem = SE.leggi(f)
    prima = json.dumps(mem)
    SE.segui(mem, barre)
    n = SE.nuovi(mem, barre, sp)
    print(f"Rimbalzi in sedute: {len(barre)} azioni controllate, {len(n)} avvisi, {len(mem['aperti'])} casi aperti, {len(mem['chiusi'])} chiusi.")
    for txt in SE.testi(n, json.loads((QUI / "sedute.json").read_text()), mem, lambda t: NOME.get(t) or NOMI_USA.get(t, t), soldi):
        print(txt) if secco else invia(txt)
    if secco:
        return
    ARCHIVIO.mkdir(exist_ok=True)
    if json.dumps(mem) != prima:
        f.write_text(json.dumps(mem))
    # se manca qualche azione si riprova al giro dopo, fino alle 19 di New York
    if len(barre) == len(RIMB["azioni"]) or ora.tz_convert(NY).hour >= 19:
        stato["_sedute"] = str(oggi.date())
    elif json.dumps(mem) != prima:
        stato["_sedute_parziale"] = ora.isoformat()      # cambia lo stato: cosi' la cache viene salvata
    STATO.write_text(json.dumps(stato))


def scarica_vix():
    """Indice della paura; se manca si va avanti senza, solo coi segnali che non lo usano."""
    for _ in range(3):
        try:
            d = yf.Ticker("^VIX").history(period="2y", interval="1d", auto_adjust=False).Close.dropna()
            if len(d) > 100:
                d.index = d.index.tz_localize(None).normalize()
                return d
        except Exception as x:
            print(f"VIX: {type(x).__name__}")
        time.sleep(2)
    return None


def rimbalzi_tempi(ora, stato, secco, dati):
    """Una volta al giorno per gruppo: cali di giorni o mesi, col tempo che serve di solito per +3% e +10%."""
    base = json.loads((TEMPI if TEMPI.exists() else QUI / "tempi.json").read_text())
    bs = json.loads((SCATTI if SCATTI.exists() else QUI / "scatti.json").read_text())
    ieri, oggi = ora.tz_localize(None).normalize() - pd.Timedelta(days=1), SE.seduta(ora)
    giri = []
    if stato.get("_tempi_crypto") != str(ieri.date()):      # la giornata delle crypto finisce a mezzanotte UTC
        b = {t: dati[t, "1d"] for t in sorted(E_CRYPTO) if (t, "1d") in dati}
        b = {t: d[d.index <= ieri] for t, d in b.items()}
        giri.append(("_tempi_crypto", ieri, {t: d for t, d in b.items() if len(d) and d.index[-1] == ieri}, len(E_CRYPTO), ora.hour >= 12))
    if oggi is not None and stato.get("_tempi_borsa") != str(oggi.date()):
        b = dict(scarica_borsa(oggi)[0])
        b.update({t: dati[t, "1d"] for t, *_ in MATERIE if (t, "1d") in dati and dati[t, "1d"].index[-1] == oggi})
        giri.append(("_tempi_borsa", oggi, b, len(RIMB["azioni"]) + len(MATERIE), ora.tz_convert(NY).hour >= 19))
    f, fs = ARCHIVIO / "tempi.json", ARCHIVIO / "scatti.json"
    vix = scarica_vix() if giri else None
    for chiave, g, barre, attesi, ultimo in giri:
        mem = T.leggi(f)
        prima = json.dumps(mem)
        T.segui(mem, barre)
        n = T.nuovi(mem, barre, base["segnali"])
        print(f"Tempi di risalita ({chiave[7:]}, {g.date()}): {len(barre)} titoli su {attesi}, {len(n)} segnali, {len(mem['aperti'])} casi aperti, {len(mem['chiusi'])} chiusi.")
        ms = SC.leggi(fs)
        prima_s = json.dumps(ms)
        SC.segui(ms, barre)
        ns = SC.nuovi(ms, barre, bs["segnali"], vix)
        print(f"Risalite improvvise ({chiave[7:]}): {len(ns)} segnali, {len(ms['aperti'])} casi aperti, {len(ms['chiusi'])} chiusi. VIX: {'non disponibile' if vix is None else round(float(vix.iloc[-1]), 1)}")
        nome = lambda t: NOME.get(t) or NOMI_USA.get(t, t)
        for txt in T.testi(n, base["prova"], mem, nome, soldi) + SC.testi(ns, bs["prova"], bs["simili"], ms, vix, nome, soldi):
            print(txt) if secco else invia(txt)
        if secco:
            continue
        ARCHIVIO.mkdir(exist_ok=True)
        cambiato = json.dumps(mem) != prima or json.dumps(ms) != prima_s
        if cambiato:
            f.write_text(json.dumps(mem))
            fs.write_text(json.dumps(ms))
        # se manca qualche titolo si riprova al giro dopo, ma non all'infinito
        if len(barre) == attesi or ultimo:
            stato[chiave] = str(g.date())
        elif cambiato:
            stato[chiave + "_parziale"] = ora.isoformat()      # cambia lo stato: cosi' la cache viene salvata
        STATO.write_text(json.dumps(stato))


def invia(txt, link=None):
    tok, chat = (os.getenv(k, "").strip() for k in ("TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"))
    if not (tok and chat):
        sys.exit("Mancano TELEGRAM_BOT_TOKEN o TELEGRAM_CHAT_ID.")
    corpo = dict(chat_id=chat, text=txt)
    if link:        # l'indirizzo sta dietro a una parola: quelli di Google News sono lunghissimi
        corpo.update(text=f'{html.escape(txt, quote=False)}\n\n<a href="{html.escape(link)}">Leggi la notizia</a>', parse_mode="HTML")
    try:
        r = requests.post(f"https://api.telegram.org/bot{tok}/sendMessage", json=corpo, timeout=20)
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
    try:
        rimbalzi_veloci(ora, stato, modo == "secco")
    except Exception as x:      # non deve fermare il resto
        print(f"rimbalzi veloci non controllati: {type(x).__name__}: {x}")
    try:
        risalite_lampo(ora, stato, modo == "secco", dati)
    except Exception as x:
        print(f"crolli veloci non controllati: {type(x).__name__}: {x}")
    try:
        crolli_lunghi(ora, stato, modo == "secco", dati)
    except Exception as x:
        print(f"::warning::crolli lunghi non controllati: {type(x).__name__}: {x}")
    try:
        avvisi_notizie(ora, stato, modo == "secco")
    except Exception as x:
        print(f"::warning::notizie non controllate: {type(x).__name__}: {x}")
    try:
        avvisi_politica(ora, stato, modo == "secco")
    except Exception as x:
        print(f"::warning::politica non controllata: {type(x).__name__}: {x}")
    try:
        rimbalzi_sedute(ora, stato, modo == "secco")
    except Exception as x:
        print(f"rimbalzi in sedute non controllati: {type(x).__name__}: {x}")
    try:
        rimbalzi_tempi(ora, stato, modo == "secco", dati)
    except Exception as x:
        print(f"tempi di risalita non controllati: {type(x).__name__}: {x}")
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
    try:
        n = rimbalzi(scarica_notte(ora), ora, stato)
    except Exception as x:      # non deve fermare il resto
        print(f"risalite notturne non controllate: {type(x).__name__}: {x}")
        n = []
    if n:
        txt = testo_rimbalzi(n)
        if modo == "secco":
            print(txt)
        else:
            invia(txt)
            print("inviate le risalite notturne:", [x["t"] for x in n])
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
    if ora.hour == 6:       # basta una volta al giorno
        risalite_nuove()
        tempi_nuovi()
        u = {t: d for t, *_ in AZIONI if (d := date_utili(t)) is not None and len(d)}
    m = I.aggiorna(ARCHIVIO, dati, u, ora)
    print(f"Modello ricalcolato: {sum(r['attiva'] for r in m['regole'])} regole attive, {sum(r['n'] for r in m['regole'])} casi.")
    if os.getenv("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a") as f:
            f.write("imparato=1\n" + ("copia=1\n" if ora.hour == 3 else ""))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "")
