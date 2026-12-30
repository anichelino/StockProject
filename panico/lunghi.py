"""Crolli lunghi: il prezzo perde molto in 2 mesi. Di quanto risale poi, e in quanto tempo recupera meta' di quello che ha perso.

La soglia e' diversa per ogni titolo: un calo che per lui capita circa una volta ogni 2 anni (dal 2010). E' scelta solo per quanto e' raro,
senza guardare che cosa e' successo dopo: cosi' i numeri non sono abbelliti (studio_lunghi.py).
Dopo un avviso ne parte un altro solo se nel frattempo il calo si e' almeno dimezzato. Si conta dalla chiusura del giorno dell'avviso.
"""
import numpy as np
import pandas as pd

SOGLIE = {"AAPL": 20, "GOOGL": 20, "MSFT": 18, "NVDA": 32, "AMZN": 22, "AVGO": 22, "META": 27, "TSM": 21, "TSLA": 36, "LLY": 18, "ASML": 24, "BRK-B": 11,
          "CAT": 23, "COIN": 49, "HSBC": 20, "JNJ": 11, "JPM": 19, "KO": 10, "LMT": 15, "MCD": 12, "MRNA": 42, "NEE": 15, "NFLX": 26, "PG": 11, "PLTR": 40,
          "PM": 17, "RHHBY": 15, "SAP": 20, "UBER": 32, "UNH": 18, "UPS": 19, "V": 15, "VZ": 14, "WMT": 13, "XOM": 18, "BTC-USD": 47, "ETH-USD": 61, "SOL-USD":
          61, "XRP-USD": 58, "BNB-USD": 52, "GLD": 13, "SLV": 23, "CPER": 17, "USO": 24, "UNG": 38, "WEAT": 20, "COCO.L": 21}
TAPPE = {False: (21, 63, 126), True: (30, 90, 180)}       # 1, 3 e 6 mesi: sedute di borsa, giorni per le crypto
NOMI_TAPPE = ("1 mese", "3 mesi", "6 mesi")
FINESTRA = {False: 42, True: 60}                          # 2 mesi
DAL = "2010"


def cr(t):
    return t.endswith("-USD")


def cali(c, W):
    m = c.rolling(W, min_periods=min(W, 20)).max()
    return (1 - c / m).to_numpy() * 100, m.to_numpy()


def eventi(c, W, X):
    """Primo giorno a -X%; ne parte un altro solo dopo che il calo si e' dimezzato."""
    o, libero = [], True
    for i, x in enumerate(cali(c, W)[0]):
        if libero and x >= X:
            o.append(i)
            libero = False
        elif not libero and x < X / 2:
            libero = True
    return o


def studia(t, d):
    """Numeri e casi di un titolo."""
    d, k = d[d.index >= DAL], cr(t)
    W, H, X, c = FINESTRA[k], TAPPE[k], SOGLIE[t], d.Close
    p, hi, lo = c.to_numpy(float), d.High.to_numpy(float), d.Low.to_numpy(float)
    calo, mx = cali(c, W)
    su = [pd.Series(hi[::-1]).rolling(h).max()[::-1].shift(-1).to_numpy() / p * 100 - 100 for h in H]
    q1 = lambda v: None if v is None or not np.isfinite(v) else round(float(v), 1)
    med = lambda v, x=.5: q1(np.quantile(v, x)) if len(v) else None
    casi = []
    for i in eventi(c, W, X):
        z, meta = slice(i + 1, i + 1 + H[2]), (p[i] + mx[i]) / 2
        if not len(hi[z]):
            continue
        s = np.flatnonzero(hi[z] >= meta)
        casi.append(dict(d=str(d.index[i].date()), calo=q1(-calo[i]), su=[q1(hi[i + 1:i + 1 + h].max() / p[i] * 100 - 100) for h in H], pieni=[i + h < len(p) for h in H],
                         giu=q1(min(0, lo[i + 1:i + 1 + H[1]].min() / p[i] * 100 - 100)), meta=int((d.index[i + 1 + s[0]] - d.index[i]).days) if len(s) else None, barre=int(s[0]) + 1 if len(s) else None))
    ok = [[sum(x["barre"] is not None and x["barre"] <= h for x in casi if x["pieni"][j]), sum(x["pieni"][j] for x in casi)] for j, h in enumerate(H)]
    bersaglio = 100 * (1 / (1 - X / 100) - 1) / 2       # il rialzo che serve per recuperare meta' del calo
    fatti = [x["meta"] if x["meta"] is not None else 10 ** 6 for x in casi if x["pieni"][2]]
    m = np.quantile(fatti, .5, method="higher") if fatti else 10 ** 6
    r = dict(X=X, n=len(casi), dal=str(d.index[0].date()), su=[[med([x["su"][j] for x in casi if x["pieni"][j]], q) for q in (.25, .5, .75)] for j in range(3)], sempre=[q1(np.nanmedian(s)) for s in su], ok=ok,
             norm=[round(float(np.mean(s[np.isfinite(s)] >= bersaglio)), 3) for s in su], tempo=None if m >= 10 ** 6 else int(m), giu=med([x["giu"] for x in casi]), peggio=min((x["giu"] for x in casi), default=None),
             adesso=[float(f"{p[-1]:.6g}"), q1(-calo[-1])], casi=[[x["d"], x["calo"], *x["su"], x["meta"], x["giu"], x["pieni"]] for x in casi[::-1]])
    r["aiuta"] = aiuta(r)
    return r


def aiuta(r):
    """Dopo il crollo e' andata meglio di un momento qualunque? (entro 3 mesi)"""
    a, n = r["ok"][1]
    return bool(n >= 4 and a / n >= r["norm"][1] + .1 and r["su"][1][1] is not None and r["su"][1][1] > r["sempre"][1])


MATERIE = ("GLD", "SLV", "CPER", "USO", "UNG", "WEAT", "COCO.L")
MERCATO_GIU = 10          # S&P 500 almeno -10% dal massimo di 2 mesi: crolla tutto il mercato


def mercato(titoli, sp):
    """Tutte le azioni insieme: meta' del calo recuperata, divisa secondo quanto aveva perso l'S&P 500 in 2 mesi il giorno dell'avviso."""
    s, out = pd.Series(-cali(sp, FINESTRA[False])[0], sp.index), {}
    for k in ("insieme", "sola"):
        x = [(c, r["norm"]) for t, r in titoli.items() if not cr(t) and t not in MATERIE for c, m in ((c, s.asof(pd.Timestamp(c[0]))) for c in r["casi"]) if c[7][1] and (m <= -MERCATO_GIU) == (k == "insieme")]
        if x:
            out[k] = dict(n=len(x), mesi=len({c[0][:7] for c, _ in x}), ok=sum(c[5] is not None and c[5] <= 92 for c, _ in x), norm=round(float(np.mean([n[1] for _, n in x])), 3), su=round(float(np.median([c[3] for c, _ in x])), 1))
    return out


def riassunto(D, nomi, sp=None):
    out = {t: dict(nome=nomi(t), **studia(t, D[t])) for t in SOGLIE if t in D}
    return dict(titoli=out, tappe=NOMI_TAPPE, soglie=SOGLIE, mercato=mercato(out, sp) if sp is not None else {})


# ---------------------------------------------------------------- dal vivo
def nuovi(barre):
    """barre: {titolo: tabella a giorni, almeno 2 anni}. Titoli che arrivano oggi alla loro soglia."""
    out = []
    for t, d in barre.items():
        if t in SOGLIE and len(d) > 100:
            c, W = d.Close.dropna(), FINESTRA[cr(t)]
            e = eventi(c, W, SOGLIE[t])
            if e and e[-1] == len(c) - 1:
                calo, mx = cali(c, W)
                out.append(dict(t=t, calo=-float(calo[-1]), prezzo=float(c.iloc[-1]), massimo=float(mx[-1])))
    return out


def tempo(g):
    return "piu' di 6 mesi" if g is None else f"{g} giorni" if g < 14 else f"{round(g / 7)} settimane" if g < 60 else f"{round(g / 30.4)} mesi"


def testi(n, titoli, nome, soldi, conti=None, sp=None):
    """conti: numeri di mercato(). sp: % dell'S&P 500 dal massimo di 2 mesi."""
    out = []
    for c in n:
        s, p, meta = titoli[c["t"]], c["prezzo"], (c["prezzo"] + c["massimo"]) / 2
        r = ["📉 CROLLO LUNGO: POSSIBILE RIPRESA IN MESI", "", f"▶ {nome(c['t'])}: {c['calo']:.0f}% in 2 mesi", f"Ora {soldi(p)}, il massimo degli ultimi 2 mesi era {soldi(c['massimo'])}.", "",
             f"E' un calo raro: dal {max(2010, int(s['dal'][:4]))} e' successo {s['n']} volte."]
        k = None if sp is None or cr(c["t"]) or c["t"] in MATERIE else "insieme" if sp <= -MERCATO_GIU else "sola"
        if k:
            r.append(f"🇺🇸 S&P 500 negli stessi 2 mesi: {sp:+.0f}%. " + ("Crolla tutto il mercato." if k == "insieme" else "Il calo e' soprattutto dell'azione."))
            if m := (conti or {}).get(k):
                r.append(f"   In questa situazione le azioni hanno recuperato meta' del calo entro 3 mesi {m['ok']} volte su {m['n']} (di solito {round(m['norm'] * 10)} su 10).")
            r.append("")
        r.append("📈 DI QUANTO risale di solito (tra parentesi, senza crollo):")
        r += [f"   entro {e}: fino a {v[1]:+.0f}% ({w:+.0f}%)" for e, v, w in zip(NOMI_TAPPE, s["su"], s["sempre"]) if v[1] is not None]
        r += [f"⏱ Meta' del calo recuperata ({soldi(meta)}) in: {tempo(s['tempo'])}", "🎯 QUANTE VOLTE ha recuperato meta' del calo (tra parentesi, lo stesso rialzo senza crollo):"]
        r += [f"   entro {e}: {a} su {b} ({round(k * 10) or 'meno di 1'} su 10)" for e, (a, b), k in zip(NOMI_TAPPE, s["ok"], s["norm"]) if b]
        r.append(f"⚠ Prima puo' scendere ancora: di solito {s['giu']:.0f}% nei 3 mesi dopo, nel caso peggiore {s['peggio']:.0f}%")
        if not s["aiuta"]:
            r.append("⚠ ATTENZIONE: per questo titolo, dopo crolli cosi', " + ("non e' andata meglio di un momento qualunque." if s["su"][1][1] is None or s["su"][1][1] <= s["sempre"][1] else "il vantaggio rispetto a un momento qualunque e' incerto."))
        if s["n"] < 15:
            r.append(f"Pochi casi ({s['n']}): numeri indicativi.")
        r += ["", "Ultime volte: " + "; ".join(f"{x[0][8:10]}/{x[0][5:7]}/{x[0][:4]} {x[3]:+.0f}% {'in 3 mesi' if x[7][1] else 'finora'}" for x in s["casi"][:3]) + "."]
        out.append("\n".join(r + ["", "\"Di solito\" = nella meta' dei casi. Statistica sul passato, non un consiglio di acquisto."]))
    return out
