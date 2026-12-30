"""Crolli veloci sui titoli piu' importanti: dopo un crollo di minuti, ore o un giorno, con il prezzo gia' lontano dal massimo di un anno,
di quanto risale e in quanto tempo.

Soglie severe, scelte in studio_stretti.py. Si conta dal prezzo di quando parte l'avviso (per i cali di un giorno: la chiusura), cosi' il salto
della notte dopo entra nel conto. Stesso codice per lo studio, per i conti di ogni notte (giornaliero.py) e per gli avvisi (avvisi.py).
"""
import json, pathlib
import numpy as np
import pandas as pd

NY = "America/New_York"
LIVELLI = (1, 2, 3, 5, 10, 15, 20)
GIORNI = ((1, "1 giorno"), (2, "2 giorni"), (5, "1 settimana"))
ORE = ((1, "1 ora"), (3, "3 ore"), (7, "1 giorno"), (14, "2 giorni"), (35, "1 settimana"))
QUARTI = ((4, "1 ora"), (12, "3 ore"), (96, "1 giorno"), (192, "2 giorni"), (672, "1 settimana"))
# Le 10 aziende piu' grandi quotate a New York per valore (29/12/2026), esclusa Berkshire che quasi non ha crolli; ASML; 5 materie prime; 5 crypto.
GRUPPI = {"AAPL": "stabili", "GOOGL": "stabili", "MSFT": "stabili", "NVDA": "mosse", "AMZN": "stabili", "AVGO": "mosse", "META": "stabili", "TSM": "stabili", "TSLA": "mosse", "LLY": "stabili",
          "ASML": "asml", "SLV": "argento", "CPER": "rame", "WEAT": "grano", "COCO.L": "cacao", "UNG": "gas", **dict.fromkeys(("BTC-USD", "ETH-USD", "SOL-USD", "XRP-USD", "BNB-USD"), "crypto")}      # in ordine di valore
MATERIE = ("argento", "rame", "grano", "cacao", "gas")
LONDRA = "COCO.L"         # il fondo sul cacao e' quotato a Londra (in dollari): orari diversi, e si guarda solo il calo di un giorno
NUOVE = {"META": "Meta (Facebook)", "AVGO": "Broadcom", "TSM": "TSMC", "COCO.L": "Cacao"}         # non sono fra i 43 titoli seguiti dagli altri avvisi
OBIETTIVI = {"stabili": (3, 5), "mosse": (3, 5), "argento": (3, 5), "crypto": (5, 10), "asml": (3, 5), "rame": (2, 3), "grano": (2, 3), "cacao": (3, 5), "gas": (3, 5)}      # rialzo % guardato entro 1 giorno e entro 1 settimana
# codice: (gruppo, passo, nome della finestra, barre, calo %, % sotto il massimo di un anno, tappe). Prima le piu' importanti.
REGOLE = {
    "g_stabili": ("stabili", "1d", "1 giorno", 1, 5, 25, GIORNI), "g_mosse": ("mosse", "1d", "1 giorno", 1, 8, 25, GIORNI), "g_argento": ("argento", "1d", "1 giorno", 1, 6, 25, GIORNI),
    "g_asml": ("asml", "1d", "1 giorno", 1, 6, 25, GIORNI), "g_rame": ("rame", "1d", "1 giorno", 1, 4, 15, GIORNI), "g_grano": ("grano", "1d", "1 giorno", 1, 3, 25, GIORNI),
    "g_cacao": ("cacao", "1d", "1 giorno", 1, 5, 25, GIORNI), "g_gas": ("gas", "1d", "1 giorno", 1, 8, 40, GIORNI),
    "o3_stabili": ("stabili", "1h", "3 ore", 3, 5, 25, ORE), "o1_stabili": ("stabili", "1h", "1 ora", 1, 4, 25, ORE),
    "o3_mosse": ("mosse", "1h", "3 ore", 3, 7, 25, ORE), "o1_mosse": ("mosse", "1h", "1 ora", 1, 6, 25, ORE),
    "o3_asml": ("asml", "1h", "3 ore", 3, 5, 25, ORE), "o1_asml": ("asml", "1h", "1 ora", 1, 4, 25, ORE), "o3_grano": ("grano", "1h", "3 ore", 3, 2, 25, ORE),
    "o5_argento": ("argento", "1h", "5 ore", 5, 7, 25, ORE), "o1_argento": ("argento", "1h", "1 ora", 1, 5, 25, ORE),
    "c15": ("crypto", "15m", "24 ore", 96, 15, 30, QUARTI), "c10": ("crypto", "15m", "3 ore", 12, 10, 30, QUARTI), "c7": ("crypto", "15m", "30 minuti", 2, 7, 30, QUARTI)}
# Azioni: distanza dal massimo su misura. MEDIA = media dei cali piu' profondi di ogni anno, 2012-2026 (% sotto il massimo di un anno, chiusure);
# la soglia e' l'80%: cosi' ogni titolo ci arriva in 8-11 anni su 15. Rifare con studio_soglie3.py. Gli altri titoli usano la soglia della regola.
MEDIA = {"AAPL": 27, "GOOGL": 23, "MSFT": 20, "NVDA": 37, "AMZN": 28, "AVGO": 27, "META": 34, "TSM": 28, "TSLA": 46, "LLY": 19, "ASML": 31}
SOTTO = {"AAPL": 21, "GOOGL": 18, "MSFT": 16, "NVDA": 30, "AMZN": 22, "AVGO": 21, "META": 27, "TSM": 22, "TSLA": 36, "LLY": 15, "ASML": 25}
# Azioni e S&P 500 (studio_sp.py, studio_sp2.py, studio_sp3.py). Se nello stesso tempo l'S&P 500 perde almeno il 2%, il crollo e' di tutto il mercato:
# risalite molto piu' frequenti che quando cade solo l'azione (dal 2010, e anche su 23 azioni non usate per scegliere), e la distanza dal massimo conta
# poco. Percio' in quel caso basta meta' della distanza.
AZIONI = ("stabili", "mosse", "asml")
MERCATO_GIU = 2
PASSO = {"1d": "1 giorno", "1h": "1 ora", "15m": "15 minuti"}
RECENTE = {"1d": (1095, "negli ultimi 3 anni"), "1h": (365, "negli ultimi 12 mesi"), "15m": (1095, "negli ultimi 3 anni")}


def massimo(d, tf, giorni=None):
    """Massimo dell'ultimo anno, barra per barra. Azioni: chiusure a giorni (per le ore, fino a ieri). Crypto: massimi delle barre da 15 minuti."""
    if tf == "15m":
        return d.High.rolling(96 * 365, min_periods=96 * 60).max()
    m = (d if tf == "1d" else giorni).Close.rolling(252, min_periods=100).max()
    if tf == "1d":
        return m
    m = m.shift(1)
    return pd.Series(m.reindex(d.index.tz_convert(NY).tz_localize(None).normalize(), method="ffill").to_numpy(), index=d.index)


def lontano(t, cod=None):
    """Quanto deve essere sotto il massimo di un anno (%) perche' l'avviso possa partire."""
    return SOTTO.get(t) or (REGOLE[cod][5] if cod else next(r[5] for r in REGOLE.values() if r[0] == GRUPPI[t]))


def mossa(sp, W, indice):
    """% dell'S&P 500 nelle stesse W barre, barra per barra (nan se manca)."""
    if sp is None or not len(sp):
        return np.full(len(indice), np.nan)
    return ((sp / sp.shift(W) - 1) * 100).reindex(indice).to_numpy(float)


def segnale(d, cod, mx, t, sp=None):
    """Barre in cui scatta la regola. mx: massimo di un anno, uno per barra o uno solo."""
    _, tf, _, W, X, _, _ = REGOLE[cod]
    sotto = lontano(t, cod)
    if REGOLE[cod][0] in AZIONI and sp is not None:
        sotto = np.where(mossa(sp, W, d.index) <= -MERCATO_GIU, sotto / 2, sotto)
    ok = ((d.Close / d.Close.shift(W) - 1) * 100 <= -X) & ((d.Close / mx - 1) * 100 <= -sotto)
    if tf != "1d":      # nelle ore conta solo il momento in cui diventa vera
        ok &= ~ok.shift(1, fill_value=False)
    return np.flatnonzero(ok.to_numpy())


def fine(ts, tf, crypto=False):
    """Istante UTC in cui finisce la barra."""
    if tf == "1d":
        return (pd.Timestamp(ts).tz_localize(None).normalize() + pd.Timedelta(hours=16)).tz_localize(NY).tz_convert("UTC")
    if tf == "15m":
        return (ts + pd.Timedelta(minutes=15)).tz_convert("UTC")
    l = ts.tz_convert(NY)
    return min(l + pd.Timedelta(hours=1), l.normalize() + pd.Timedelta(hours=16)).tz_convert("UTC")


def _dopo(d, tf, tappe):
    """Per ogni barra: prezzo di partenza, e massimo e minimo % raggiunti entro ogni tappa. Con le barre da 15 minuti si parte una barra dopo."""
    r = 1 if tf == "15m" else 0
    H, L, C = (d[k].to_numpy(float) for k in ("High", "Low", "Close"))
    p = np.r_[d.Open.to_numpy(float)[2:], np.nan, np.nan] if r else C
    su, giu = [], []
    for h, _ in tappe:
        su.append(pd.Series(H[::-1]).rolling(h).max()[::-1].shift(-1 - r).to_numpy() / p * 100 - 100)
        giu.append(pd.Series(L[::-1]).rolling(h).min()[::-1].shift(-1 - r).to_numpy() / p * 100 - 100)
    return p, np.array(su), np.array(giu), r


def studia(cod, D, MX, nomi, oggi, sp=None):
    """Numeri di una regola su tutti i titoli del gruppo e l'elenco dei casi."""
    gr, tf, fin, W, X, sotto, tappe = REGOLE[cod]
    cr, dist, casi, base = gr == "crypto", 1 if tf == "1d" else tappe[2][0], [], {}
    for t, d in D.items():
        p, su, giu, r = _dopo(d, tf, tappe)
        H = d.High.to_numpy(float)
        base[t] = [[float(np.nanmean(np.where(np.isnan(s), np.nan, s >= g))) if np.isfinite(s).any() else np.nan for s in su] for g in LIVELLI]
        u, S5 = -10 ** 9, mossa(sp, W, d.index)
        for i in segnale(d, cod, MX[t], t, sp):
            if i < u + dist or i + 1 + r >= len(d) or not np.isfinite(p[i]):
                continue
            u, q = i, H[i + 1 + r:i + 1 + r + tappe[-1][0]] / p[i] * 100 - 100
            quando = fine(d.index[i], tf, cr) - pd.Timedelta(hours=4.5 if t == LONDRA else 0)
            casi.append(dict(t=t, quando=quando, sp=float(S5[i]), calo=(d.Close.iloc[i] / d.Close.iloc[i - W] - 1) * 100, su=su[:, i], giu=giu[:, i], pieno=len(q) == tappe[-1][0],
                             ore=[int(np.argmax(q >= g)) + 1 if len(q) and q.max() >= g else None for g in LIVELLI]))
    if not casi:
        return None
    casi.sort(key=lambda c: c["quando"], reverse=True)
    conta = lambda x: _conta(x, tappe, tf, base, oggi)
    v = dict(gr=gr, tf=tf, finestra=fin, W=W, X=X, sotto=sotto, tappe=[t[1] for t in tappe], dal=str(min(d.index[0] for d in D.values()).date()), recente=RECENTE[tf][1], obiettivi=OBIETTIVI[gr], **conta(casi))
    if gr in AZIONI and sp is not None:      # gli stessi conti, divisi: crolla tutto il mercato, o soprattutto l'azione
        v["mercato"] = {k: conta(x) for k, x in (("insieme", [c for c in casi if c["sp"] <= -MERCATO_GIU]), ("sola", [c for c in casi if c["sp"] > -MERCATO_GIU])) if x}
        k = [LIVELLI.index(g) for g in v["obiettivi"]]
        j = v["tappe"].index("1 giorno")
        v["titoli"] = {t: {m: [int(sum(c["su"][j] >= LIVELLI[k[0]] for c in x)), int(sum(c["su"][-1] >= LIVELLI[k[1]] for c in x)), len(x)]
                           for m, x in (("insieme", [c for c in casi if c["t"] == t and c["sp"] <= -MERCATO_GIU]), ("sola", [c for c in casi if c["t"] == t and c["sp"] > -MERCATO_GIU]))} for t in D}
    q1 = lambda v: None if v is None or not np.isfinite(v) else round(float(v), 1)
    v["casi"] = [[nomi(c["t"]), int(c["quando"].timestamp() // 60), q1(c["calo"]), [q1(x) for x in c["su"]], q1(c["giu"][2]), q1(c["sp"])] for c in casi[:80]]
    return v


def _conta(casi, tappe, tf, base, oggi):
    S, G, T = np.array([c["su"] for c in casi]), np.array([c["giu"] for c in casi]), [c["t"] for c in casi]
    q1 = lambda v: None if v is None or not np.isfinite(v) else round(float(v), 1)
    med = lambda v, x=.5: q1(np.quantile(v[np.isfinite(v)], x)) if np.isfinite(v).any() else None
    rec = np.array([c["quando"] >= oggi - pd.Timedelta(days=RECENTE[tf][0]) for c in casi])
    griglia = lambda S: [[[int((S[:, j] >= g).sum()), int(np.isfinite(S[:, j]).sum())] for j in range(len(tappe))] for g in LIVELLI]
    B = np.nanmean([base[t] for t in T], axis=0)
    attesa = []
    for k, g in enumerate(LIVELLI):      # barre che servono nella meta' dei casi; None: piu' di una settimana
        v = [c["ore"][k] if c["ore"][k] else 10 ** 6 for c in casi if c["pieno"] or c["ore"][k]]
        m = np.quantile(v, .5, method="higher") if v else 10 ** 6
        attesa.append(None if m >= 10 ** 6 else int(m))
    return dict(n=len(casi), giorni=len({c["quando"].date() for c in casi}), griglia=griglia(S), recenti=griglia(S[rec]) if rec.any() else None, norm=[[round(float(x), 3) for x in r] for r in B], attesa=attesa,
             su=[[med(S[:, j], x) for x in (.25, .5, .75)] for j in range(len(tappe))], giu=[med(G[:, j]) for j in range(len(tappe))])


def grandi(d, cr, scatta):
    """Le risalite piu' forti di un titolo dal 2012, in un giorno e in una settimana, e che cosa era successo prima.
    scatta: giorni da avviso, None se il titolo non e' fra quelli importanti."""
    c, q1 = d.Close, lambda v: None if pd.isna(v) else round(float(v), 1)
    d1, sett, out = (c / c.shift() - 1) * 100, 7 if cr else 5, {}
    pk, gap = (c / c.rolling(365 if cr else 252, min_periods=60).max() - 1) * 100, (d.Open / c.shift() - 1) * 100
    for k, h in (("1", 1), ("7", sett)):
        su = ((c / c.shift(h) - 1) * 100).where(d.index >= "2012")
        presi, righe = [], []
        for i in np.argsort(-su.fillna(-999).to_numpy()):
            if len(righe) == 10 or i <= h or not su.iloc[i] > 0:
                break
            if any(abs(i - j) < h for j in presi):
                continue
            presi.append(i)
            j = i - h
            righe.append([str(d.index[j].date()), str(d.index[i].date()), q1(su.iloc[i]), None if cr or k == "7" else q1(gap.iloc[i]), q1(d1.iloc[j]), q1(pk.iloc[j]), None if scatta is None else int(scatta[j])])
        out[k] = righe
    return out


def riassunto(giorni, ore, quarti, nomi, oggi, sp=None):
    """giorni: tutti i titoli. ore: azioni importanti e argento. quarti: crypto a 15 minuti. sp: chiusure dell'S&P 500 {"1d", "1h"}."""
    sp = sp or {}
    D = {"1d": giorni, "1h": ore, "15m": quarti}
    MX, R = {tf: {t: massimo(d, tf, giorni.get(t)) for t, d in x.items() if t in GRUPPI} for tf, x in D.items()}, {}
    for cod, (gr, tf, *_) in REGOLE.items():
        da = {"1d": "2010"}.get(tf, "2000")
        x = {t: d[d.index >= da] for t, d in D[tf].items() if GRUPPI.get(t) == gr and len(d) > 200}
        if x and (s := studia(cod, x, {t: MX[tf][t][MX[tf][t].index >= da] for t in x}, nomi, oggi, sp.get(tf) if gr in AZIONI else None)):
            R[cod] = s
    g, presi, tutti = {}, 0, 0
    for t, d in giorni.items():
        gr, s = GRUPPI.get(t), None
        if gr and gr != "crypto":
            s = np.zeros(len(d), bool)
            s[segnale(d, "g_" + gr, MX["1d"][t], t, sp.get("1d"))] = True
            if gr not in MATERIE:
                su = ((d.Close / d.Close.shift() - 1).to_numpy() * 100 >= 10) & (d.index >= "2012")
                presi, tutti = presi + int((su & np.r_[False, s[:-1]]).sum()), tutti + int(su.sum())
        g[t] = dict(nome=nomi(t), **grandi(d, t.endswith("-USD"), s))
    adesso = {}
    for t, gr in GRUPPI.items():
        tf = "15m" if gr == "crypto" else "1d"
        if t in D[tf]:
            c = float(D[tf][t].Close.iloc[-1])
            adesso[t] = [nomi(t), float(f"{c:.6g}"), round((c / float(MX[tf][t].iloc[-1]) - 1) * 100, 1)]
    if (c := sp.get("1d")) is not None:
        c = c.dropna()
        p = float(c.iloc[-1])
        adesso_sp = dict(giorno=str(c.index[-1].date()), prezzo=round(p, 1), oggi=round((p / float(c.iloc[-2]) - 1) * 100, 1), due_mesi=round((p / float(c.iloc[-42:].max()) - 1) * 100, 1), massimo=round((p / float(c.iloc[-252:].max()) - 1) * 100, 1))
    else:
        adesso_sp = None
    return dict(sp=adesso_sp, mercato_giu=MERCATO_GIU, regole=R, livelli=LIVELLI, gruppi=GRUPPI, grandi=g, presi=[presi, tutti], adesso=adesso, sotto={t: lontano(t) for t in GRUPPI}, media=MEDIA)


# ---------------------------------------------------------------- dal vivo
FRESCO = {"1h": pd.Timedelta(minutes=50), "15m": pd.Timedelta(minutes=40)}


def in_quarti(x):
    """Barre da 5 minuti -> 15 minuti."""
    return x.resample("15min").agg({"Open": "first", "High": "max", "Low": "min", "Close": "last"}).dropna()


def nuovi(barre, massimi, ora, sp=None):
    """barre: {passo: {titolo: tabella}}, massimi: {titolo: massimo dell'ultimo anno}.
    Per i giorni l'ultima barra e' la seduta di oggi, anche se mancano pochi minuti alla chiusura."""
    out, sp = {}, sp or {}
    for cod, (gr, tf, _, W, X, _, _) in REGOLE.items():
        for t, d in barre.get(tf, {}).items():
            if GRUPPI.get(t) != gr or t in out or t not in massimi:        # una regola per titolo: la prima e' la piu' importante
                continue
            if tf != "1d":
                n = len(d)
                while n and fine(d.index[n - 1], tf, gr == "crypto") > ora:
                    n -= 1
                adesso, d = float(d.Close.iloc[-1]) if len(d) else None, d.iloc[:n]
            if len(d) <= W + 1:
                continue
            s = segnale(d, cod, massimi[t], t, sp.get(tf) if gr in AZIONI else None)
            if not len(s) or (s[-1] != len(d) - 1 if tf == "1d" else ora - fine(d.index[s[-1]], tf, gr == "crypto") > FRESCO[tf]):
                continue
            i, C = int(s[-1]), d.Close
            p = float(C.iloc[i]) if tf == "1d" else adesso
            if p > float(C.iloc[i]) * 1.03:       # gia' risalito: avviso inutile
                continue
            m = float(mossa(sp.get(tf), W, d.index)[i]) if gr in AZIONI else np.nan
            out[t] = dict(t=t, regola=cod, sp=round(m, 1) if np.isfinite(m) else None, contesto=None if not np.isfinite(m) else "insieme" if m <= -MERCATO_GIU else "sola", calo=round((float(C.iloc[i]) / float(C.iloc[i - W]) - 1) * 100, 1), prezzo=p, massimo=round((p / massimi[t] - 1) * 100, 1))
    return list(out.values())


def durata(b, tf, cr):
    """Barre -> tempo in parole."""
    if b is None:
        return "piu' di 1 settimana"
    if tf == "1d":
        return "il giorno dopo" if b == 1 else f"{b} giorni di borsa"
    ore = b if tf == "1h" else b / 4
    if ore < 1:
        return f"{round(ore * 60)} minuti"
    g = 24 if cr else 6.5
    if ore <= g:
        return "1 ora" if round(ore) == 1 else f"{round(ore)} ore" + ("" if cr else " di borsa")
    return f"{int(np.ceil(ore / g))} giorni" + ("" if cr else " di borsa")


def su10(a, n=None):
    if n is None:
        a, n = a
    x = round(a / n * 10) if n else 0
    return "?" if not n else f"{10 if a == n else min(x, 9)} su 10" if x or not a else "meno di 1 su 10"


def testi(n, regole, nome, soldi, utili=lambda t: False, per_messaggio=4):
    n = [c for c in n if c["regola"] in regole]
    gruppi = [(TITOLI[m], [c for c in n if c.get("contesto") == m]) for m in ("insieme", None, "sola")]
    return [x for titolo, g in gruppi for x in _testi(g, titolo, regole, nome, soldi, utili, per_messaggio)]


TITOLI = {"insieme": "⚡ CROLLO VELOCE CON TUTTO IL MERCATO: POSSIBILE RISALITA", None: "⚡ CROLLO VELOCE: POSSIBILE RISALITA", "sola": "⚡ CROLLO VELOCE SOLO DELL'AZIONE: SEGNALE PIU' DEBOLE"}


def _testi(n, titolo, regole, nome, soldi, utili, per_messaggio):
    out = []
    for k in range(0, len(n), per_messaggio):
        r = [titolo]
        for c in n[k:k + per_messaggio]:
            s, p, m = regole[c["regola"]], c["prezzo"], c.get("contesto")
            suo = s.get("mercato", {}).get(m)
            s = {**s, **suo} if suo and suo["n"] >= 5 else s
            cr, j = s["gr"] == "crypto", s["tappe"].index("1 giorno")
            g1, g7 = (LIVELLI.index(x) for x in s["obiettivi"])
            r += ["", f"▶ {nome(c['t'])}: {c['calo']:.1f}% in {s['finestra']}", f"Ora {soldi(p)}, {abs(c['massimo']):.0f}% sotto il massimo dell'ultimo anno (soglia per questo titolo: {lontano(c['t'], c['regola']) / (2 if m == 'insieme' else 1):g}%).", ""]
            if m:
                r += [f"\U0001F1FA\U0001F1F8 S&P 500 nello stesso tempo: {c['sp']:+.1f}%", "Crolla tutto il mercato: in passato, dopo crolli cosi', le azioni sono risalite molto piu' spesso." if m == "insieme" else
                      "Il mercato non crolla: di solito dietro c'e' una notizia dell'azienda, e in passato e' risalita meno spesso. Controlla il motivo.", ""]
            r += [
                  f"\U0001F4C8 DI QUANTO risale di solito ({s['n']} crolli simili{' con il mercato in crollo' if m == 'insieme' and suo and suo['n'] >= 5 else ' della sola azione' if m and suo and suo['n'] >= 5 else ''} dal {pd.Timestamp(s['dal']).year}):"]
            r += [f"   entro {e}: fino a {v[1]:+.1f}% ({soldi(p * (1 + v[1] / 100))})" for e, v in zip(s["tappe"], s["su"]) if v[1] is not None and e != "2 giorni"]
            r.append("⏱ IN QUANTO TEMPO di solito:")
            r += [f"   +{g}%: {durata(b, s['tf'], cr)}" for g, b in zip(LIVELLI, s["attesa"]) if g in (2, 3, 5, 10) and b]
            r.append("\U0001F3AF QUANTE VOLTE (tra parentesi, senza crollo):")
            for i, z, e in ((g1, j, "1 giorno"), (g7, -1, "1 settimana")):
                r.append(f"   +{LIVELLI[i]}% entro {e}: {su10(s['griglia'][i][z])} ({su10(s['norm'][i][z], 1)})" + (f"; {s['recente']} {s['recenti'][i][z][0]} su {s['recenti'][i][z][1]}" if s["recenti"] else ""))
            a, b = s["griglia"][g1][j]
            if m and b and a / b < s["norm"][g1][j] + .1:
                r.append("⚠ In questa situazione, entro 1 giorno non e' andata meglio di un momento qualunque.")
            z = s.get("titoli", {}).get(c["t"], {}).get(m)
            if z and z[2]:
                r.append(f"   Solo {nome(c['t'])}, stessa situazione: {z[0]} su {z[2]} entro 1 giorno, {z[1]} su {z[2]} entro 1 settimana")
            r.append(f"⚠ Prima puo' scendere ancora: di solito {min(0, s['giu'][j]):.1f}% entro 1 giorno, {min(0, s['giu'][-1]):.1f}% entro 1 settimana")
            if s["n"] < 30:
                r.append(f"Pochi casi ({s['n']}): numeri meno sicuri.")
            if utili(c["t"]):
                r.append("⚠ C'e' di mezzo la trimestrale: e' una notizia vera, non solo panico.")
        out.append("\n".join(r + ["", "\"Di solito\" = nella meta' dei casi. Statistica sul passato, non un consiglio di acquisto."]))
    return out
