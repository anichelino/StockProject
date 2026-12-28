"""Azioni: dopo un forte calo dal massimo, il prezzo tocca +3% entro 1-2 settimane o 2-3 mesi?

Barre giornaliere. La regola si valuta dopo la chiusura di New York; il +3% si conta dall'apertura della seduta dopo.
Stesso codice per lo studio (studio_lenti.py) e per gli avvisi. Gli esiti dal vivo stanno in archivio/lenti.json.
"""
import json, pathlib
import numpy as np
import pandas as pd
import yfinance as yf
import motore as M

G, H = 3.0, 63
NY = "America/New_York"
# codice: (etichetta, sedute della finestra, calo % dal massimo, calo minimo dell'S&P 500 dal suo massimo nelle stesse sedute). Prima le piu' forti.
REGOLE = {"s15": ("1 settimana", 5, 15, 4.5), "t25m": ("3 mesi", 63, 25, 7.5), "t25": ("3 mesi", 63, 25, None)}
TAPPE = ((5, "1 settimana"), (10, "2 settimane"), (21, "1 mese"), (42, "2 mesi"), (63, "3 mesi"))
COL = ["Open", "High", "Low", "Close"]
COL_ORDINE = ("Close", "Open", "High", "Low")


def scatti(d, cod, sp):
    _, W, X, mk = REGOLE[cod]
    ii, pp = M.scatti(d.Close.to_numpy(float), W, X)
    if mk and len(ii):
        s = ((sp / sp.rolling(W + 1).max() - 1) * 100).reindex(d.index).to_numpy()
        k = s[ii] <= -mk
        ii, pp = ii[k], pp[k]
    return ii, pp


def casi(t, d, cod, sp, recenti=False):
    """Tutti i casi passati, uno alla volta. Gli ultimi 3 mesi sono esclusi: l'esito non e' ancora completo (recenti=True li tiene, con ok=None se in corso)."""
    C, O, Hi, L = (d[k].to_numpy(float) for k in COL_ORDINE)
    T, n, out, libero = d.index, len(C), [], -1
    for i, q in zip(*scatti(d, cod, sp)):
        a = i + 1
        if i <= libero or a >= n or (a + H > n and not recenti):
            continue
        p = O[a]
        s = np.flatnonzero(Hi[a:a + H] >= p * (1 + G / 100))
        j = int(s[0]) if len(s) else min(H, n - a) - 1
        out.append(dict(t=t, regola=cod, inizio=T[q], scatto=T[i], calo=(C[i] / C[q] - 1) * 100, da=p, ok=True if len(s) else False if a + H <= n else None, sedute=j + 1,
                        tocco=T[a + j] if len(s) else None, sotto=(L[a:a + j + 1].min() / p - 1) * 100, fine=G if len(s) else (C[a + j] / p - 1) * 100))
        libero = a + j
    return out



# ---------------------------------------------------------------- dal vivo
def seduta(ora):
    """Data della seduta appena finita, solo fra le 16:15 e le 20 di New York."""
    ny = ora.tz_convert(NY)
    return ny.tz_localize(None).normalize() if ny.weekday() < 5 and 16.25 <= ny.hour + ny.minute / 60 < 20 else None


def scarica(azioni, oggi):
    x = yf.download(azioni + ["^GSPC"], period="1y", interval="1d", group_by="ticker", auto_adjust=False, progress=False, threads=True)
    out = {}
    for t in azioni + ["^GSPC"]:
        if t in x.columns.get_level_values(0):
            d = x[t][COL].dropna()
            if len(d) > 80 and d.index[-1] == oggi:
                out[t] = d
    sp = out.pop("^GSPC", None)
    return out, None if sp is None else sp.Close


def leggi(f):
    f = pathlib.Path(f)
    return json.loads(f.read_text()) if f.exists() else dict(aperti=[], chiusi=[])


def segui(mem, barre):
    restano = []
    for c in mem["aperti"]:
        d = barre.get(c["t"])
        z = None if d is None else d[d.index > pd.Timestamp(c["scatto"])].iloc[:H]
        if z is None or not len(z):
            restano.append(c)
            continue
        p = float(z.Open.iloc[0])       # riletto ogni volta: cosi' un frazionamento non lo falsa
        s = np.flatnonzero(z.High.to_numpy(float) >= p * (1 + G / 100))
        if len(s):
            g = str(z.index[s[0]].date())
            mem["chiusi"].append(dict(c, ok=True, sedute=int(s[0]) + 1, tocco=g, chiuso=g))
        elif len(z) == H:
            mem["chiusi"].append(dict(c, ok=False, sedute=None, tocco=None, chiuso=str(z.index[-1].date())))
        else:
            restano.append(c)
    mem["aperti"] = restano


def nuovi(mem, barre, sp):
    """Regole scattate all'ultima chiusura. Un solo avviso per titolo, il piu' forte."""
    out = {}
    for cod in REGOLE:
        forti = list(REGOLE)[:list(REGOLE).index(cod)]
        for t, d in barre.items():
            if any(c["t"] == t and c["regola"] == cod for c in mem["aperti"]):
                continue
            ii, pp = scatti(d, cod, sp)
            if not len(ii) or ii[-1] != len(d) - 1:
                continue
            g = str(d.index[-1].date())
            if any(c["t"] == t and c["regola"] == cod and c["chiuso"] >= g for c in mem["chiusi"]):
                continue
            C = d.Close
            c = dict(t=t, regola=cod, inizio=str(d.index[pp[-1]].date()), scatto=g, calo=round((float(C.iloc[-1]) / float(C.iloc[pp[-1]]) - 1) * 100, 1), prezzo=float(C.iloc[-1]))
            coperto = any(a["t"] == t and a["regola"] in forti for a in mem["aperti"])
            mem["aperti"].append(c)
            if not coperto:
                out[t] = c
    return list(out.values())


def testi(n, stat, mem, nome, soldi):
    """Un messaggio per regola, con tutti i titoli insieme: nei crolli ne scattano molti lo stesso giorno."""
    out = []
    gg = lambda s: f"{s[8:10]}/{s[5:7]}"
    for cod, (fin, _, X, mk) in REGOLE.items():
        g = [c for c in n if c["regola"] == cod]
        if not g:
            continue
        s, v = stat[cod], [c for c in mem["chiusi"] if c["regola"] == cod]
        r = [f"\U0001F4C8 POSSIBILE +3% NELLE PROSSIME SETTIMANE - {len(g)} {'azione' if len(g) == 1 else 'azioni'}", ""]
        r += [f"{nome(c['t'])}: {c['calo']:.1f}% dal massimo del {gg(c['inizio'])}, ora {soldi(c['prezzo'])} (+3% = {soldi(c['prezzo'] * 1.03)})" for c in g]
        r += ["", f"Dopo cali cosi' (almeno {X}% dal massimo in {fin}{', con il mercato in forte calo' if mk else ''}) il prezzo ha toccato +3% dall'apertura dopo (tra parentesi, di solito):"]
        for h, e in TAPPE:
            k = s["entro"][str(h)] + sum(c["ok"] and c["sedute"] <= h for c in v)
            r.append(f"- entro {e}: {k / (s['n'] + len(v)) * 100:.0f}% ({s['norm'][str(h)] * 100:.0f}%)")
        r.append(f"Casi: {s['n'] + len(v)} dal 1990. Dal 2020, entro 3 mesi: {s['rec_ok']} su {s['rec_n']}.")
        if v:
            r.append(f"Avvisi seguiti dal vivo: {sum(c['ok'] for c in v)} riusciti su {len(v)}.")
        r += ["", f"Il rischio: prima del +3% e' sceso di un altro {abs(s['sotto']):.0f}% (tipico), oltre il {abs(s['sotto10']):.0f}% in un caso su 10. "
              f"Quando il +3% non e' arrivato, dopo 3 mesi era a {s['persi']:+.0f}% (tipico).", "Statistica sul passato: quasi sicuro non vuol dire sicuro. Non e' un consiglio di acquisto."]
        out.append("\n".join(r))
    return out
