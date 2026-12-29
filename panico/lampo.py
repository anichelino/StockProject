"""Risalite lampo: dopo un crollo di minuti, ore o un giorno, di quanto risale il prezzo e in quanto tempo.

Si conta dal prezzo di quando parte l'avviso (per i cali di un giorno: la chiusura), cosi' il salto della notte dopo entra nel conto.
Stesso codice per lo studio, per i conti di ogni notte (giornaliero.py) e per gli avvisi (avvisi.py).
"""
import json, pathlib
import numpy as np
import pandas as pd

NY = "America/New_York"
LIVELLI = (1, 2, 3, 5, 10, 15, 20)
GIORNI = ((1, "1 giorno"), (2, "2 giorni"), (5, "1 settimana"))
ORE = ((1, "1 ora"), (3, "3 ore"), (7, "1 giorno"), (14, "2 giorni"), (35, "1 settimana"))
QUARTI = ((4, "1 ora"), (12, "3 ore"), (26, "1 giorno"), (52, "2 giorni"), (130, "1 settimana"))
QUARTI_C = ((4, "1 ora"), (12, "3 ore"), (96, "1 giorno"), (192, "2 giorni"), (672, "1 settimana"))
# codice: (gruppi, passo, nome della finestra, barre, calo %, % sotto il massimo del mese, tappe). Prima le piu' forti di ogni passo.
REGOLE = {
    "g_agitate": ("agitate", "1d", "1 giorno", 1, 5, 30, GIORNI), "g_medie": ("medie", "1d", "1 giorno", 1, 5, 20, GIORNI),
    "g_calme": ("calme", "1d", "1 giorno", 1, 5, 15, GIORNI), "g_materie": ("materie", "1d", "1 giorno", 1, 5, 25, GIORNI),
    "o_agitate1": ("agitate", "1h", "1 ora", 1, 5, 20, ORE), "o_agitate": ("agitate", "1h", "3 ore", 3, 7, 0, ORE),
    "o_medie": ("medie", "1h", "3 ore", 3, 7, 0, ORE), "o_calme": ("calme", "1h", "3 ore", 3, 5, 0, ORE), "o_materie": ("materie", "1h", "1 ora", 1, 5, 0, ORE),
    "m_agitate": ("agitate", "15m", "30 minuti", 2, 3, 0, QUARTI),
    "c10": ("crypto", "15m", "30 minuti", 2, 10, 0, QUARTI_C), "c7": ("crypto", "15m", "30 minuti", 2, 7, 0, QUARTI_C), "c5": ("crypto", "15m", "30 minuti", 2, 5, 0, QUARTI_C)}
MESE = {"1d": 21, "1h": 140}
PASSO = {"1d": "1 giorno", "1h": "1 ora", "15m": "15 minuti"}


def segnale(d, cod):
    """Barre in cui scatta la regola (condizione vera adesso, non vera alla barra prima)."""
    gr, tf, _, W, X, sotto, _ = REGOLE[cod]
    c = d.Close
    ok = (c / c.shift(W) - 1) * 100 <= -X
    if sotto:
        ok &= (c / c.rolling(MESE[tf] + 1, min_periods=MESE[tf] // 2).max() - 1) * 100 <= -sotto
    if tf == "15m" and gr != "crypto":       # solo cali dentro la stessa seduta
        g = pd.Series(d.index.tz_convert(NY).date, index=d.index)
        ok &= g == g.shift(W)
    if tf != "1d":
        ok &= ~ok.shift(1, fill_value=False)
    return np.flatnonzero(ok.to_numpy())


def fine(ts, tf, crypto=False):
    """Istante UTC in cui finisce la barra."""
    if tf == "1d":
        return (pd.Timestamp(ts).tz_localize(None).normalize() + pd.Timedelta(hours=16)).tz_localize(NY).tz_convert("UTC")
    if crypto or tf == "15m":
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


def studia(cod, D, nomi, oggi):
    """Numeri di una regola su tutti i titoli del gruppo e l'elenco dei casi."""
    gr, tf, fin, W, X, sotto, tappe = REGOLE[cod]
    cr, dist, casi, base = gr == "crypto", 1 if tf == "1d" else tappe[2][0], [], {}
    for t, d in D.items():
        p, su, giu, r = _dopo(d, tf, tappe)
        H = d.High.to_numpy(float)
        base[t] = [[float(np.nanmean(np.where(np.isnan(s), np.nan, s >= g))) if np.isfinite(s).any() else np.nan for s in su] for g in LIVELLI]
        u = -10 ** 9
        for i in segnale(d, cod):
            if i < u + dist or i + 1 + r >= len(d) or not np.isfinite(p[i]):
                continue
            u, q = i, H[i + 1 + r:i + 1 + r + tappe[-1][0]] / p[i] * 100 - 100
            quando = fine(d.index[i], tf, cr)
            casi.append(dict(t=t, quando=quando, calo=(d.Close.iloc[i] / d.Close.iloc[i - W] - 1) * 100, su=su[:, i], giu=giu[:, i], pieno=len(q) == tappe[-1][0],
                             ore=[int(np.argmax(q >= g)) + 1 if len(q) and q.max() >= g else None for g in LIVELLI]))
    if not casi:
        return None
    casi.sort(key=lambda c: c["quando"], reverse=True)
    S, G, T = np.array([c["su"] for c in casi]), np.array([c["giu"] for c in casi]), [c["t"] for c in casi]
    q1 = lambda v: None if v is None or not np.isfinite(v) else round(float(v), 1)
    med = lambda v, x=.5: q1(np.quantile(v[np.isfinite(v)], x)) if np.isfinite(v).any() else None
    rec = np.array([c["quando"] >= oggi - pd.Timedelta(days=365) for c in casi])
    griglia = lambda S: [[[int((S[:, j] >= g).sum()), int(np.isfinite(S[:, j]).sum())] for j in range(len(tappe))] for g in LIVELLI]
    B = np.nanmean([base[t] for t in T], axis=0)
    attesa = []
    for k, g in enumerate(LIVELLI):      # barre che servono nella meta' dei casi; None: piu' di una settimana
        v = [c["ore"][k] if c["ore"][k] else 10 ** 6 for c in casi if c["pieno"] or c["ore"][k]]
        m = np.quantile(v, .5, method="higher") if v else 10 ** 6
        attesa.append(None if m >= 10 ** 6 else int(m))
    v = dict(gr=gr, tf=tf, finestra=fin, W=W, X=X, sotto=sotto, tappe=[t[1] for t in tappe], n=len(casi), giorni=len({c["quando"].date() for c in casi}), dal=str(min(d.index[0] for d in D.values()).date()),
             griglia=griglia(S), recenti=griglia(S[rec]) if rec.any() else None, norm=[[round(float(x), 3) for x in r] for r in B], attesa=attesa,
             su=[[med(S[:, j], x) for x in (.25, .5, .75)] for j in range(len(tappe))], giu=[med(G[:, j]) for j in range(len(tappe))])
    v["casi"] = [[nomi(c["t"]), int(c["quando"].timestamp() // 60), q1(c["calo"]), [q1(x) for x in c["su"]], q1(c["giu"][2])] for c in casi[:80]]
    return v


def grandi(t, d, gr, simili):
    """Le risalite piu' forti di un titolo dal 2012, in un giorno e in una settimana, e che cosa era successo prima."""
    cr, c = gr == "crypto", d.Close
    d1, sett = (c / c.shift() - 1) * 100, 7 if cr else 5
    pk, gap, q1 = (c / c.rolling(31 if cr else 22, min_periods=5).max() - 1) * 100, (d.Open / c.shift() - 1) * 100, lambda v: None if pd.isna(v) else round(float(v), 1)
    cod = "g_" + simili
    scatta = np.zeros(len(d), bool)
    if cod in REGOLE:
        scatta[segnale(d, cod)] = True
    out = {}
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
            righe.append([str(d.index[j].date()), str(d.index[i].date()), q1(su.iloc[i]), None if cr or k == "7" else q1(gap.iloc[i]), q1(d1.iloc[j]), q1(pk.iloc[j]), int(scatta[max(0, j - (0 if k == "1" else 2)):j + 1].any())])
        out[k] = righe
    return out


def riassunto(giorni, ore, quarti, simili, nomi, oggi):
    """giorni/ore/quarti: {titolo: barre}. simili: {titolo: gruppo}."""
    D, R = {"1d": {t: d[d.index >= "2012"] for t, d in giorni.items()}, "1h": ore, "15m": quarti}, {}
    for cod, (gr, tf, *_) in REGOLE.items():
        x = {t: d for t, d in D[tf].items() if simili.get(t) == gr and len(d) > 200}
        if x and (s := studia(cod, x, nomi, oggi)):
            R[cod] = s
    g = {t: dict(nome=nomi(t), **grandi(t, d, "crypto" if simili[t] == "crypto" else "", simili[t])) for t, d in giorni.items()}
    # quanti dei giorni da +10% delle azioni arrivano il giorno dopo un crollo da avviso
    n = ok = 0
    for t, d in D["1d"].items():
        if simili[t] in ("crypto", "materie"):
            continue
        su = (d.Close / d.Close.shift() - 1).to_numpy() * 100 >= 10
        s = np.zeros(len(d), bool)
        s[segnale(d, "g_" + simili[t])] = True
        n, ok = n + int(su.sum()), ok + int((su & np.r_[False, s[:-1]]).sum())
    return dict(regole=R, livelli=LIVELLI, gruppi=simili, grandi=g, presi=[ok, n])


def in_quarti(x):
    """Barre da 5 minuti -> 15 minuti."""
    return x.resample("15min").agg({"Open": "first", "High": "max", "Low": "min", "Close": "last"}).dropna()


# ---------------------------------------------------------------- dal vivo
FRESCO = {"1h": pd.Timedelta(minutes=50), "15m": pd.Timedelta(minutes=40)}


def nuovi(barre, simili, ora):
    """barre: {passo: {titolo: tabella}}. Per i giorni l'ultima barra e' la seduta di oggi, anche se mancano pochi minuti alla chiusura."""
    out = {}
    for cod, (gr, tf, _, W, X, sotto, _) in REGOLE.items():
        for t, d in barre.get(tf, {}).items():
            if simili.get(t) != gr or t in out:        # una regola per titolo: la prima e' la piu' importante
                continue
            if tf != "1d":
                n = len(d)
                while n and fine(d.index[n - 1], tf, gr == "crypto") > ora:
                    n -= 1
                adesso, d = float(d.Close.iloc[-1]) if len(d) else None, d.iloc[:n]
            if len(d) <= W + 1:
                continue
            s = segnale(d, cod)
            if not len(s) or (s[-1] != len(d) - 1 if tf == "1d" else ora - fine(d.index[s[-1]], tf, gr == "crypto") > FRESCO[tf]):
                continue
            i, C = int(s[-1]), d.Close
            p = float(C.iloc[i]) if tf == "1d" else adesso
            calo = (float(C.iloc[i]) / float(C.iloc[i - W]) - 1) * 100
            if p > float(C.iloc[i]) * 1.03:       # gia' risalito: avviso inutile
                continue
            m = float(C.iloc[-(MESE.get(tf, 0) + 1):].max()) if sotto else None
            out[t] = dict(t=t, regola=cod, calo=round(calo, 1), prezzo=p, massimo=None if m is None else round((p / m - 1) * 100, 1))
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
    out, n = [], [c for c in n if c["regola"] in regole]
    for k in range(0, len(n), per_messaggio):
        r = ["⚡ CROLLO VELOCE: POSSIBILE RISALITA LAMPO"]
        for c in n[k:k + per_messaggio]:
            s, p = regole[c["regola"]], c["prezzo"]
            cr, j = s["gr"] == "crypto", s["tappe"].index("1 giorno")
            k3 = LIVELLI.index(5 if cr or s["gr"] == "agitate" else 3)
            r += ["", f"▶ {nome(c['t'])}", f"E' sceso del {abs(c['calo']):.1f}% in {s['finestra']}" + (f" ed e' {abs(c['massimo']):.0f}% sotto il massimo del mese" if c["massimo"] else "") + f". Ora {soldi(p)}.",
                  f"Dopo {s['n']} crolli simili (dal {pd.Timestamp(s['dal']).year}, titoli dello stesso tipo), di solito:",
                  "\U0001F4C8 DI QUANTO risale:"]
            r += [f"   entro {e}: fino a {v[1]:+.1f}% ({soldi(p * (1 + v[1] / 100))})" for e, v in zip(s["tappe"], s["su"]) if v[1] is not None and e != "2 giorni"]
            r.append("⏱ IN QUANTO TEMPO:")
            r += [f"   +{g}%: {durata(b, s['tf'], cr)}" for g, b in zip(LIVELLI, s["attesa"]) if g in (2, 3, 5, 10) and b]
            a = s["griglia"][k3]
            r += [f"\U0001F3AF +{LIVELLI[k3]}% raggiunto: {su10(a[j])} entro 1 giorno (di solito {su10(s['norm'][k3][j], 1)}), {su10(a[-1])} entro 1 settimana ({su10(s['norm'][k3][-1], 1)})",
                  f"⚠ Entro 1 giorno scende di solito anche di un altro {abs(min(0, s['giu'][j])):.1f}%"]
            if utili(c["t"]):
                r.append("⚠ C'e' di mezzo la trimestrale: in questi casi il rimbalzo e' meno frequente.")
            if (pd.Timestamp.now() - pd.Timestamp(s["dal"])).days < 200:
                r.append("Dati di pochi mesi: numeri ancora poco sicuri.")
        out.append("\n".join(r + ["", "\"Di solito\" = nella meta' dei casi. Le notizie non si possono prevedere.", "Statistica sul passato, non un consiglio di acquisto."]))
    return out
