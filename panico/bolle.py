"""Rialzi estremi: il prezzo corre lontanissimo dal vecchio massimo. Quanto spesso, dopo, cala forte?

"Estremo" si misura su quanto si muove di solito il titolo (z): Coca-Cola a +25% in un mese e' strana quanto Tesla a +100%.
Serve anche che almeno meta' del rialzo stia sopra il vecchio massimo (il piu' alto dell'anno prima che partisse la corsa).
Due avvisi: RIALZO (il giorno in cui diventa estremo, a due livelli) e CEDE (il primo calo netto dal picco).
I numeri vengono da circa 190 azioni dal 1995, 7 materie prime e 5 crypto (studio_bolle5.py -> bolle.json): sui soli titoli seguiti i casi sarebbero troppo pochi.
"""
import json
import pathlib

import numpy as np
import pandas as pd

MESI = (("1 mese", 21), ("3 mesi", 63), ("6 mesi", 126))
MATERIE = {"GLD", "SLV", "CPER", "USO", "UNG", "WEAT", "COCO.L"}
LIVELLI = {"az": (5, 7), "ma": (4, 5), "cr": (6, 8)}
CEDE = {"az": 20, "ma": 10}         # % sotto il picco. Per le crypto non aggiunge niente: dopo il primo calo non e' andata peggio di un momento qualunque
CALI = {"az": (10, 20, 30), "ma": (5, 10, 15), "cr": (10, 20, 30)}
DATI = json.loads(f.read_text()) if (f := pathlib.Path(__file__).parent / "bolle.json").exists() else {}


def gruppo(t):
    return "cr" if t.endswith("-USD") else "ma" if t in MATERIE else "az"


def passo(t):
    return 365 / 252 if t.endswith("-USD") else 1


def corsa(c, t):
    """Per ogni giorno: z piu' alto fra 1, 3 e 6 mesi (0 se non e' abbastanza sopra il vecchio massimo), e quale finestra."""
    k, A = passo(t), round(252 * passo(t))
    v, zz = c.pct_change().rolling(A, min_periods=100).std() * 100, []
    for _, g in MESI:
        w = round(g * k)
        r = (c / c.shift(w) - 1) * 100
        o = (c / c.shift(w).rolling(A, min_periods=round(120 * k)).max() - 1) * 100
        zz.append((r / (v.shift(w) * np.sqrt(w))).where((o >= r / 2) & (r > 0), 0).fillna(0))
    z = pd.concat(zz, axis=1).to_numpy()
    return z.max(1), z.argmax(1)


def primi(s, n):
    """I giorni veri che non ne hanno altri nei 3 mesi prima."""
    s = pd.Series(np.asarray(s, bool))
    return np.flatnonzero(s & ~s.shift(1, fill_value=False).rolling(n, min_periods=1).max().astype(bool))


def eventi(c, t):
    """{(tipo, livello): posizioni}. tipo: 'rialzo' o 'cede'."""
    n, g, z = round(63 * passo(t)), gruppo(t), corsa(c, t)[0]
    out = {("rialzo", m): primi(z >= m, n) for m in LIVELLI[g]}
    if g in CEDE:
        caldo = pd.Series(z >= LIVELLI[g][0]).rolling(n, min_periods=1).max().astype(bool)
        giu = (c / c.rolling(n, min_periods=5).max() - 1).to_numpy() * 100 <= -CEDE[g]
        out["cede", LIVELLI[g][0]] = primi(caldo & giu, n)
    return out


def nuovi(barre):
    """barre: {titolo: tabella a giorni, 2 anni}. Titoli che oggi fanno scattare un avviso (il piu' forte)."""
    out = []
    for t, d in barre.items():
        c = d.Close.dropna()
        if len(c) < 300 * passo(t):
            continue
        e = [k for k, i in eventi(c, t).items() if len(i) and i[-1] == len(c) - 1]
        if e:
            k = max(e, key=lambda x: (x[0] == "cede", x[1]))
            out.append(dict(t=t, tipo=k[0], livello=k[1], **foto(c, t)))
    return out


def foto(c, t):
    n, (z, j) = round(63 * passo(t)), corsa(c, t)
    i = len(c) - 1 - int(np.argmax(z[-n:][::-1])) if z[-n:].max() > 0 else len(c) - 1      # il giorno piu' estremo degli ultimi 3 mesi
    w = round(MESI[j[i]][1] * passo(t))
    picco = float(c.iloc[-n:].max())
    return dict(z=float(z[-1]), rialzo=float(c.iloc[i] / c.iloc[i - w] - 1) * 100, mesi=MESI[j[i]][0], vecchio=float(c.iloc[max(0, i - w - round(252 * passo(t))):i - w + 1].max()),
                prezzo=float(c.iloc[-1]), picco=picco, sotto=float(c.iloc[-1] / picco - 1) * 100)


def adesso(t, c):
    """Per la pagina: di quanto deve salire per l'avviso (1, 3, 6 mesi), quanto e' salito, quanto e' vicino."""
    k, A, m = passo(t), round(252 * passo(t)), LIVELLI[gruppo(t)][0]
    v, soglie, sale = c.pct_change().rolling(A, min_periods=100).std() * 100, [], []
    for _, g in MESI:
        w = round(g * k)
        soglie.append(round(float(m * v.iloc[-1 - w] * np.sqrt(w))))
        sale.append(round(float(c.iloc[-1] / c.iloc[-1 - w] - 1) * 100, 1))
    caldo = corsa(c, t)[0][-round(63 * k):].max() >= m
    return dict(soglie=soglie, sale=sale, caldo=bool(caldo), prezzo=float(f"{c.iloc[-1]:.6g}"))


def su10(x):
    return "quasi 10 su 10" if x >= .95 else f"{round(x * 10)} su 10"


def testi(n, nome, soldi):
    out = []
    for c in n:
        g = gruppo(c["t"])
        s, forte = DATI[g][f"{c['tipo']}{c['livello']}"], c["livello"] == LIVELLI[g][1]
        if c["tipo"] == "rialzo":
            r = ["🎈 RIALZO " + ("PAZZESCO" if forte else "ESTREMO") + ": RISCHIO DI CROLLO", "", f"▶ {nome(c['t'])}: {c['rialzo']:+.0f}% in {c['mesi']}", f"Ora {soldi(c['prezzo'])}, il vecchio massimo era {soldi(c['vecchio'])}."]
        else:
            r = ["🎈📉 DOPO IL RIALZO ESTREMO HA INIZIATO A CEDERE", "", f"▶ {nome(c['t'])}: {c['sotto']:.0f}% dal picco di {soldi(c['picco'])}", f"Ora {soldi(c['prezzo'])}. Prima era salito del {c['rialzo']:.0f}% in {c['mesi']}."]
        chi = {"az": f"{s['titoli']} azioni diverse", "ma": f"{s['titoli']} materie prime", "cr": f"{s['titoli']} crypto"}[g]
        r += ["", f"Casi simili in passato: {s['n']}, su {chi}.", "📉 QUANTO SPESSO e' poi calato, nei 3 mesi dopo (tra parentesi, in un momento qualunque):"]
        r += [f"   almeno {v}%: {su10(a)} ({su10(b)})" for v, a, b in zip(CALI[g], s["cala"], s["norm"])]
        r += [f"⏱ Punto piu' basso: di solito {s['giu']:.0f}%, dopo circa {round(s['giorni'] / 7)} settimane",
              f"⚠ Non e' sicuro: prima di scendere di solito sale ancora del {s['prima']:.0f}%, e dopo 3 mesi era piu' in alto {su10(s['alto'])} volte.".replace(" su 10 volte", " volte su 10")]
        if s["n"] < 25:
            r.append(f"Pochi casi ({s['n']}): numeri indicativi.")
        out.append("\n".join(r + ["", "Serve a non comprare in cima o a proteggere un guadagno. Scommettere sul ribasso e' molto rischioso. Statistica sul passato, non un consiglio."]))
    return out
