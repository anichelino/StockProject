"""Azioni: dopo un crollo, +3% in UNA sola seduta e +10% in una o piu' sedute.

Barre giornaliere, dal 1962 dove esistono. Le condizioni si guardano dopo la chiusura di New York; il rialzo si conta
dall'apertura della seduta dopo ("toccare" = il massimo della seduta ci arriva).
Stesso codice per lo studio, per i conti di ogni notte (giornaliero.py) e per gli avvisi. Esiti dal vivo: archivio/sedute.json.
"""
import json, pathlib
import numpy as np
import pandas as pd
import yfinance as yf

NY = "America/New_York"
RECENTE = "2012"        # circa gli ultimi 15 anni
# codice: (rialzo % cercato, sedute di tempo). Prima le piu' forti.
REGOLE = {"g3": (3, 1), "d30": (10, 63), "d25": (10, 63)}
TESTO = {"g3": "almeno -7% in una seduta o -15% in tre, su un titolo gia' molto agitato (oscillazioni di almeno il 12% al giorno)",
         "d30": "almeno -30% dal massimo in due settimane, con l'S&P 500 giu' di almeno il 7,5%",
         "d25": "almeno -25% dal massimo in due settimane, con l'S&P 500 giu' di almeno il 7,5%"}
TAPPE = ((1, "1 seduta"), (5, "1 settimana"), (10, "2 settimane"), (21, "1 mese"), (63, "3 mesi"))
COL = ["Open", "High", "Low", "Close"]


def calo(c, W):
    """% sotto la chiusura piu' alta delle ultime W sedute."""
    return (c / c.rolling(W + 1).max() - 1) * 100


def condizione(d, cod, sp):
    c = d.Close
    if cod == "g3":
        return ((((d.High / d.Low - 1) * 100).rolling(5).mean() >= 12) & ((calo(c, 1) <= -7) | (calo(c, 3) <= -15))).to_numpy()
    return ((calo(c, 10) <= -int(cod[1:])) & (calo(sp, 10).reindex(d.index) <= -7.5)).to_numpy()


def finestra(cod, d, i):
    """Seduta del massimo da cui si misura il calo (g3: quella delle due soglie superata, la piu' lunga se entrambe)."""
    W = 10 if cod != "g3" else 3 if calo(d.Close.iloc[max(0, i - 3):i + 1], min(3, i)).iloc[-1] <= -15 else 1
    x = d.Close.to_numpy(float)[i - W:i + 1]
    return i - int(np.argmax(x[::-1]))


def casi(t, d, cod, sp, recenti=False):
    """Casi passati, uno alla volta: finche' uno e' aperto non ne parte un altro. recenti=True tiene anche quelli in corso (ok=None)."""
    G, H = REGOLE[cod]
    O, Hi, L, C = (d[k].to_numpy(float) for k in COL)
    T, n, out, libero = d.index, len(C), [], -1
    for i in np.flatnonzero(condizione(d, cod, sp)):
        a = i + 1
        if i < libero or a >= n or (a + H > n and not recenti):
            continue
        p, q = O[a], finestra(cod, d, i)
        s = np.flatnonzero(Hi[a:a + H] >= p * (1 + G / 100))
        j = int(s[0]) if len(s) else min(H, n - a) - 1
        out.append(dict(t=t, regola=cod, inizio=T[q], scatto=T[i], calo=(C[i] / C[q] - 1) * 100, da=p, ok=True if len(s) else False if a + H <= n else None, sedute=j + 1,
                        tocco=T[a + j] if len(s) else None, sotto=(L[a:a + j + 1].min() / p - 1) * 100, fine=(C[a + j] / p - 1) * 100))
        libero = a + j
    return out


def tocca(d, G, H):
    """Quota di giorni qualunque in cui il prezzo tocca +G% entro H sedute."""
    O, Hi = d.Open.to_numpy(float), d.High.to_numpy(float)
    return float((np.lib.stride_tricks.sliding_window_view(Hi, H).max(axis=1) >= O[:len(O) - H + 1] * (1 + G / 100)).mean())


def riassunto(D, sp):
    """{regola: numeri} e l'elenco di tutti i casi, anche in corso."""
    S, tutti = {}, []
    q1 = lambda v: None if pd.isna(v) else round(float(v), 1)
    for cod, (G, H) in REGOLE.items():
        x = [c for t, d in D.items() for c in casi(t, d, cod, sp, True)]
        tutti += x
        e = pd.DataFrame([c for c in x if c["ok"] is not None and (c["ok"] or len(D[c["t"]].loc[c["scatto"]:]) > H)])
        # un caso recente gia' riuscito conta solo quando sono passate tutte le sedute: altrimenti i riusciti sarebbero gonfiati
        e = e[[len(D[c.t].loc[c.scatto:]) > H for c in e.itertuples()]]
        e["ok"] = e.ok.astype(bool)
        r, tp = e[e.scatto >= RECENTE], [h for h, _ in TAPPE if h <= H]
        en = lambda g: {str(h): int((g.ok & (g.sedute <= h)).sum()) for h in tp}
        nn = {(t, h): tocca(D[t], G, h) for t in set(e.t) for h in tp}
        S[cod] = dict(n=len(e), ok=int(e.ok.sum()), entro=en(e), norm={str(h): round(float(np.mean([nn[t, h] for t in e.t])), 3) for h in tp}, rec_n=len(r), rec_ok=int(r.ok.sum()), rec=en(r),
                      sotto=q1(e.sotto.median()), sotto10=q1(e.sotto.quantile(.1)), peggio=q1(e.sotto.min()), persi=q1(e[~e.ok].fine.median()), giorni=int(e.scatto.nunique()),
                      prima3=round(float((e.sotto <= -3).mean()), 2), dal=int(e.scatto.min().year))
    tutti.sort(key=lambda c: c["scatto"], reverse=True)
    return S, tutti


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
        G, H = REGOLE[c["regola"]]
        d = barre.get(c["t"])
        z = None if d is None else d[d.index > pd.Timestamp(c["scatto"])].iloc[:H]
        if z is None or not len(z):
            restano.append(c)
            continue
        p = float(z.Open.iloc[0])       # riletto ogni volta: cosi' un frazionamento non lo falsa
        s = np.flatnonzero(z.High.to_numpy(float) >= p * (1 + G / 100))
        if len(s):
            mem["chiusi"].append(dict(c, ok=True, sedute=int(s[0]) + 1, chiuso=str(z.index[s[0]].date())))
        elif len(z) == H:
            mem["chiusi"].append(dict(c, ok=False, sedute=None, chiuso=str(z.index[-1].date())))
        else:
            restano.append(c)
    mem["aperti"] = restano


def nuovi(mem, barre, sp):
    """Condizioni vere all'ultima chiusura. Per il +10% un solo avviso per titolo, il piu' forte."""
    out = []
    for cod in REGOLE:
        for t, d in barre.items():
            if any(c["t"] == t and c["regola"] == cod for c in mem["aperti"]) or not condizione(d, cod, sp)[-1]:
                continue
            i, C = len(d) - 1, d.Close
            q = finestra(cod, d, i)
            c = dict(t=t, regola=cod, inizio=str(d.index[q].date()), scatto=str(d.index[i].date()), calo=round((float(C.iloc[i]) / float(C.iloc[q]) - 1) * 100, 1), prezzo=float(C.iloc[i]))
            coperto = cod == "d25" and any(a["t"] == t and a["regola"] == "d30" for a in mem["aperti"])
            mem["aperti"].append(c)
            if not coperto:
                out.append(c)
    return out


def testi(n, stat, mem, nome, soldi):
    """Un messaggio per regola, con tutti i titoli insieme: nei crolli ne scattano molti lo stesso giorno."""
    out = []
    gg = lambda s: f"{s[8:10]}/{s[5:7]}"
    for cod, (G, H) in REGOLE.items():
        g = [c for c in n if c["regola"] == cod]
        if not g:
            continue
        s, v = stat[cod], [c for c in mem["chiusi"] if c["regola"] == cod]
        quante = f"{len(g)} {'azione' if len(g) == 1 else 'azioni'}"
        r = [f"⚡ POSSIBILE +3% NELLA PROSSIMA SEDUTA - {quante}" if H == 1 else f"\U0001F4C8 POSSIBILE +10% IN UNA O PIU' SEDUTE - {quante}", ""]
        r += [f"{nome(c['t'])}: {c['calo']:.1f}% dal {gg(c['inizio'])}, ora {soldi(c['prezzo'])} (+{G}% = {soldi(c['prezzo'] * (1 + G / 100))})" for c in g]
        r += ["", f"Segnale: {TESTO[cod]}."]
        k = lambda h: s["entro"][str(h)] + sum(c["ok"] and c["sedute"] <= h for c in v)
        N = s["n"] + len(v)
        if H == 1:
            r += [f"In passato la seduta dopo ha toccato +3% dall'apertura {k(1)} volte su {N} ({k(1) / N * 100:.0f}%). In un giorno qualunque: {s['norm']['1'] * 100:.0f}%.",
                  f"Dal {RECENTE}: {s['rec_ok']} su {s['rec_n']}."]
        else:
            r.append("In passato il prezzo ha toccato +10% dall'apertura dopo (tra parentesi, di solito):")
            r += [f"- entro {e}: {k(h) / N * 100:.0f}% ({s['norm'][str(h)] * 100:.0f}%)" for h, e in TAPPE]
            r.append(f"Casi: {N}. Dal {RECENTE}, entro 3 mesi: {s['rec_ok']} su {s['rec_n']}.")
        r.append(f"Su 30 aziende andate peggio negli anni: {s['deb'] / s['deb_n'] * 100:.0f}%{'' if H == 1 else ' entro 3 mesi'}.")
        if v:
            r.append(f"Avvisi seguiti dal vivo: {sum(c['ok'] for c in v)} riusciti su {len(v)}.")
        r.append("")
        if H == 1:
            r.append(f"Il rischio: sono titoli che si muovono molto in tutte e due le direzioni. Nella stessa seduta sono anche scesi di almeno il 3% in {s['prima3'] * 100:.0f} casi su 100. Senza +3%, a fine seduta erano a {s['persi']:+.0f}% (tipico).")
        else:
            r.append(f"Il rischio: prima del +10% e' sceso di un altro {abs(s['sotto']):.0f}% (tipico), oltre il {abs(s['sotto10']):.0f}% in un caso su 10.")
        r.append("Statistica sul passato, non una certezza. Non e' un consiglio di acquisto.")
        out.append("\n".join(r))
    return out
