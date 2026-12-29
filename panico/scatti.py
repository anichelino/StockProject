"""Risalite importanti in poco tempo (2 settimane). Quanto e in quanto tempo deve scendere prima un titolo?

La soglia e' su misura: il rialzo che il titolo, negli ultimi 15 anni, ha toccato in 2 settimane partendo da circa 1 giorno su 10
(Coca-Cola +5%, Apple +10%, Tesla +15%; mai oltre il 15%).
Barre giornaliere, tutto lo storico, ma gli ultimi 15 anni pesano 10 volte di piu' e devono contenere almeno 5 casi. Segnale: il giorno in cui la chiusura arriva a -X% dal
massimo delle ultime W sedute. Il rialzo si conta dall'apertura dopo ed e' "toccato" col massimo del giorno. Ogni titolo ha due segnali:
"n" (sempre) e "p" (solo quando c'e' paura sui mercati: VIX almeno 30; non per le crypto). Si tiene quello con la quota di riusciti
piu' alta; con pochi casi la quota e' corretta verso quella dei titoli che si muovono in modo simile.
Stesso codice per studio, conti di ogni notte e avvisi. La prova anno per anno (scatti.json, "prova") dice quanto reggono davvero.
"""
import json, pathlib
import numpy as np
import pandas as pd
from tempi import ANNI, RECENTE, pulisci

SOGLIE = np.array([4, 5, 6, 7, 8, 10, 12, 15])
PESO_VECCHIO, MIN_RECENTI = .1, 5
FINESTRE = {"3g": ("3 giorni", 3, 3), "1s": ("1 settimana", 5, 7), "2s": ("2 settimane", 10, 14), "1m": ("1 mese", 21, 30), "2m": ("2 mesi", 42, 60), "3m": ("3 mesi", 63, 90), "6m": ("6 mesi", 126, 180)}
CALI = (5, 7, 10, 12, 15, 20, 25, 30, 40, 50)
PAURA = 30          # VIX
FASCE_VIX = ((0, 20), (20, 30), (30, 999))
MIN_CASI, CORREZIONE = 12, 15
TAPPE = (("1 settimana", 5, 7), ("2 settimane", 10, 14), ("1 mese", 21, 30), ("3 mesi", 63, 90))
FASCE_CALO = ((5, 10), (10, 15), (15, 20), (20, 30), (30, 40), (40, 100))
FASCE_DURATA = (("fino a 1 settimana", 0, 5, 7), ("1-2 settimane", 5, 10, 14), ("2-4 settimane", 10, 21, 30), ("1-3 mesi", 21, 63, 90), ("3-6 mesi", 63, 126, 180), ("6-12 mesi", 126, 252, 365))
passi = lambda cr: [t[2 if cr else 1] for t in TAPPE]


def segnale(c, W, X, paura=None):
    giu = (c / c.rolling(W + 1, min_periods=min(W + 1, 22)).max() - 1).to_numpy() * 100 <= -X
    if paura is not None:
        giu = giu & paura
    return np.flatnonzero(giu & ~np.r_[False, giu[:-1]])


def esiti(d, cr):
    """Per ogni giorno: massimo e minimo % dall'apertura dopo, entro ogni tappa (nan se il tempo non e' ancora passato)."""
    O, H, L, n = d.Open.to_numpy(float), d.High.to_numpy(float), d.Low.to_numpy(float), len(d)
    p, out = np.r_[O[1:], np.nan], {}
    for j, h in enumerate(passi(cr)):
        a, b = np.full(n, np.nan), np.full(n, np.nan)
        if n > h:
            v = np.lib.stride_tricks.sliding_window_view
            a[:n - h], b[:n - h] = v(H[1:], h).max(axis=1), v(L[1:], h).min(axis=1)
        out[f"su{j}"], out[f"giu{j}"] = (a / p - 1) * 100, (b / p - 1) * 100
    return pd.DataFrame(out, index=d.index)


def soglia(d, cr, oggi):
    """Rialzo % importante per questo titolo."""
    q = esiti(d, cr).su1.loc[oggi - pd.DateOffset(years=ANNI):].quantile(.9)
    return int(SOGLIE[np.argmin(np.abs(np.log(SOGLIE / max(q, 1))))])


def fascia(d, gr):
    """Gruppo di titoli simili: le azioni si dividono per quanto si muovono di solito in un giorno."""
    if gr != "azioni":
        return gr
    v = d.Close.pct_change().tail(252 * ANNI).std() * 100
    return "calme" if v < 1.6 else "medie" if v < 2.4 else "agitate"


def ha_paura(d, vix):
    return (vix.reindex(d.index, method="ffill") >= PAURA).to_numpy()


def casi(t, d, vix, gr):
    """Tutti i casi, distanziati di almeno 2 settimane."""
    cr, out = gr == "crypto", []
    es = esiti(d, cr).to_numpy()
    dist, pa = passi(cr)[1], ha_paura(d, vix)
    for f, (_, ws, wc) in FINESTRE.items():
        for X in CALI:
            for m in ((0,) if cr else (0, 1)):
                u = -999
                for i in segnale(d.Close, wc if cr else ws, X, pa if m else None):
                    if i >= u + dist and i < len(d) - 1:
                        out.append((t, f, X, m, d.index[i], i, *es[i]))
                        u = i
    return pd.DataFrame(out, columns=["t", "f", "X", "m", "scatto", "i"] + [f"{a}{j}" for j in range(len(TAPPE)) for a in ("su", "giu")])


def migliori(E, simili, soglie, oggi):
    """I segnali migliori di ogni titolo (m=0 sempre, m=1 con paura): quota di risalite entro 2 settimane, corretta verso i titoli simili."""
    e = E[E.su1.notna()]
    e = e.assign(s=e.t.map(simili), ok=e.su1 >= e.t.map(soglie), rec=e.scatto >= oggi - pd.DateOffset(years=ANNI))
    e["w"] = np.where(e.rec, 1., PESO_VECCHIO)
    e["wo"] = e.w * e.ok
    k = ["f", "X", "m"]
    a = e.groupby(["s"] + k)[["w", "wo"]].sum()
    b = e.groupby(["t", "s"] + k).agg(n=("ok", "size"), r=("rec", "sum"), w=("w", "sum"), wo=("wo", "sum")).reset_index()
    pr = (a.wo / a.w).reindex(pd.MultiIndex.from_frame(b[["s"] + k])).to_numpy()
    b["p"] = (b.wo + CORREZIONE * pr) / (b.w + CORREZIONE)
    b = b[(b.n >= MIN_CASI) & (b.r >= MIN_RECENTI)]
    return b.sort_values(["p", "n"], ascending=False).groupby(["t", "m"]).head(1)


def durata_calo(D, gruppo, soglie):
    """Quanto e in quanto tempo deve scendere: quota di giorni seguiti da una risalita importante entro 2 settimane, per calo e durata dal massimo di un anno.
    Tra parentesi la quota solita degli stessi titoli."""
    R = []
    for t, d in D.items():
        cr = gruppo[t] == "crypto"
        W, c = 365 if cr else 252, d.Close
        m = c.rolling(W + 1, min_periods=60)
        x = pd.DataFrame(dict(gr=gruppo[t], calo=-(c / m.max() - 1) * 100, dur=m.apply(lambda v: len(v) - 1 - np.argmax(v), raw=True), su=esiti(d, cr).su1))
        x = x[x.su.notna()]
        x["ok"] = x.su >= soglie[t]
        x["base"] = x.ok.mean()
        R.append(x)
    x, out = pd.concat(R), {}
    for gr, z in x.groupby("gr"):
        k = 3 if gr == "crypto" else 2
        out[gr] = []
        for a, b in FASCE_CALO:
            riga = []
            for fd in FASCE_DURATA:
                q = z[(z.calo >= a) & (z.calo < b) & (z.dur > (_giu(fd) if k == 3 else fd[1])) & (z.dur <= fd[k])]
                riga.append([len(q), round(float(q.ok.mean()), 3), round(float(q.base.mean()), 3)] if len(q) >= 60 else [len(q), None, None])
            out[gr].append(riga)
    return out


def _giu(fd):
    """Inizio della fascia in giorni di calendario (crypto): la fine di quella prima."""
    i = FASCE_DURATA.index(fd)
    return FASCE_DURATA[i - 1][3] if i else 0


def riassunto(D, gruppo, vix, oggi):
    D = {t: pulisci(t, d) for t, d in D.items()}
    simili = {t: fascia(d, gruppo[t]) for t, d in D.items()}
    E = pd.concat([casi(t, d, vix, gruppo[t]) for t, d in D.items()], ignore_index=True)
    soglie = {t: soglia(d, gruppo[t] == "crypto", oggi) for t, d in D.items()}
    B, per = migliori(E, simili, soglie, oggi), dict(list(E.groupby(["t", "f", "X", "m"])))
    out, gg, q1 = {t: dict(gr=gruppo[t], simili=simili[t], G=soglie[t], s={}, casi={}) for t in D}, lambda x: str(x.date()), lambda v: round(float(v), 1)
    for b in B.itertuples():
        d, cr = D[b.t], gruppo[b.t] == "crypto"
        g, es, W, H3 = per[b.t, b.f, b.X, b.m], esiti(d, cr), FINESTRE[b.f][2 if cr else 1], passi(cr)[-1]
        v = g[g.su1.notna()]
        r, k = v[v.scatto >= RECENTE], "p" if b.m else "n"
        G = soglie[b.t]
        def quota(j, G=G):
            q = g[g[f"su{j}"].notna()]
            return [int((q[f"su{j}"] >= G).sum()), len(q)]
        out[b.t]["s"][k] = dict(G=G, f=b.f, X=int(b.X), W=W, dist=passi(cr)[1], H=H3, entro=[quota(j) for j in range(len(TAPPE))], norm=[round(float((es[f"su{j}"].dropna() >= G).mean()), 3) for j in range(len(TAPPE))],
                                dieci=[quota(j, 10) for j in range(len(TAPPE))], rec=[int((r.su1 >= G).sum()), len(r)], giu=[int((v.giu1 <= -G).sum()), len(v)], sotto=q1(v.giu1.median()), ultimo=gg(g.scatto.max()))
        c, O, Hi, righe = d.Close.to_numpy(float), d.Open.to_numpy(float), d.High.to_numpy(float), []
        for x in g.itertuples():
            i, j = x.i, max(0, x.i - W) + int(np.argmax(c[max(0, x.i - W):x.i + 1]))
            s = np.flatnonzero(Hi[i + 1:i + 1 + H3] >= O[i + 1] * (1 + G / 100))
            n = int(s[0]) + 1 if len(s) else None
            righe.append([gg(d.index[j]), gg(x.scatto), q1((c[i] / c[j] - 1) * 100), gg(d.index[i + n]) if n else None, n if n else 0 if i + H3 < len(d) else None, None if pd.isna(x.giu1) else q1(x.giu1)])
        out[b.t]["casi"][k] = righe[::-1]
    return out, durata_calo(D, gruppo, soglie)


# ---------------------------------------------------------------- dal vivo
def leggi(f):
    f = pathlib.Path(f)
    return json.loads(f.read_text()) if f.exists() else dict(aperti=[], chiusi=[])


def segui(mem, barre):
    restano = []
    for c in mem["aperti"]:
        d = barre.get(c["t"])
        z = None if d is None else d[d.index > pd.Timestamp(c["scatto"])].iloc[:c["H"]]
        if z is None or not len(z):
            restano.append(c)
            continue
        s = np.flatnonzero(z.High.to_numpy(float) >= float(z.Open.iloc[0]) * (1 + c["G"] / 100))
        if len(s) and c.get("giorni") is None:
            c["giorni"] = int(s[0]) + 1
        # resta aperto almeno 2 settimane anche se riuscito: nel frattempo lo stesso segnale non si ripete
        if len(z) == c["H"] or (c.get("giorni") and len(z) >= c["dist"]):
            mem["chiusi"].append(dict(c, ok=c.get("giorni") is not None))
        else:
            restano.append(c)
    mem["aperti"] = restano


def nuovi(mem, barre, segn, vix):
    """Segnali scattati all'ultima chiusura. Se scattano tutti e due, si avvisa una volta sola con quello di paura."""
    out = []
    for t, d in barre.items():
        trovati = []
        for k, s in segn.get(t, {}).items():
            if len(d) <= s["W"] or (k == "p" and vix is None):
                continue
            p = segnale(d.Close, s["W"], s["X"], ha_paura(d, vix) if k == "p" else None)
            if not len(p) or p[-1] != len(d) - 1:
                continue
            prima = [c["scatto"] for c in mem["aperti"] + mem["chiusi"] if c["t"] == t and c["k"] == k]
            if prima and int((d.index > pd.Timestamp(max(prima))).sum()) < s["dist"]:
                continue
            x = d.Close.iloc[-s["W"] - 1:]
            c = dict(t=t, k=k, G=s["G"], H=s["H"], dist=s["dist"], inizio=str(x.idxmax().date()), scatto=str(d.index[-1].date()), calo=round((float(x.iloc[-1]) / float(x.max()) - 1) * 100, 1), prezzo=float(x.iloc[-1]))
            mem["aperti"].append(c)
            trovati.append(dict(c, s=s))
        if trovati:
            out.append(max(trovati, key=lambda c: c["k"] == "p"))
    return out


def forza(p):
    x = p["ok"] / p["n"] / p["base"]
    return "forte" if x >= 2 else "medio" if x >= 1.3 else "debole"


def prova_per(prova, simili, k, vix):
    """Quanto hanno reso davvero gli avvisi cosi' su titoli simili: con lo stesso livello di paura se i casi bastano."""
    if k == "n" and vix is not None and simili != "crypto":
        a = next(a for a, b in FASCE_VIX if vix < b)
        if (p := prova.get(f"{simili}|n|{a}")) and p["n"] >= 20:
            return p
    return prova.get(f"{simili}|{k}")


def testi(n, prova, simili, mem, vix, nome, soldi, per_messaggio=6):
    out = []
    dt = lambda s: f"{s[8:10]}/{s[5:7]}"
    pc = lambda a: f"{a[0] / a[1] * 100:.0f}%" if a[1] else "?"
    v = None if vix is None else float(vix.dropna().iloc[-1])
    n = [dict(c, p=prova_per(prova, simili[c["t"]], c["k"], v)) for c in n]
    n.sort(key=lambda c: -(c["p"]["ok"] / c["p"]["n"] / c["p"]["base"] if c["p"] else 0))
    for i in range(0, len(n), per_messaggio):
        g = n[i:i + per_messaggio]
        r = ["\U0001F680 POSSIBILE RISALITA IMPORTANTE IN POCO TEMPO"]
        if v is not None and any(simili[c["t"]] != "crypto" for c in g):
            r += ["", f"Paura sui mercati (VIX): {v:.0f}, " + ("alta. In passato quasi tutte le risalite improvvise delle azioni dopo un calo sono arrivate cosi'." if v >= PAURA else "bassa. In passato, senza paura generale, le azioni dopo un calo sono schizzate su poco piu' del solito." if v < 20 else "media.")]
        for c in g:
            s, G, p = c["s"], c["G"], c["p"]
            r += ["", f"{nome(c['t'])}: {c['calo']:.1f}% dal massimo del {dt(c['inizio'])}, ora {soldi(c['prezzo'])}" + (f" - segnale {forza(p)}" if p else ""),
                  f"Obiettivo +{G}% = {soldi(c['prezzo'] * (1 + G / 100))}. Dopo cali di almeno {s['X']}% in {FINESTRE[s['f']][0]}{' con VIX sopra 30' if c['k'] == 'p' else ''} (tra parentesi, di solito):",
                  "- " + ", ".join(f"{TAPPE[j][0]} {pc(s['entro'][j])} ({s['norm'][j] * 100:.0f}%)" for j in range(len(TAPPE)))]
            if G != 10:
                r.append(f"- +10%: 2 settimane {pc(s['dieci'][1])}, 1 mese {pc(s['dieci'][2])}, 3 mesi {pc(s['dieci'][3])}")
            r += [f"- casi {s['entro'][1][1]}; dal {RECENTE} riusciti in 2 settimane {s['rec'][0]} su {s['rec'][1]}",
                  f"- nelle stesse 2 settimane e' sceso di oltre il {G}% in {s['giu'][0]} casi su {s['giu'][1]}"]
            if p:
                r.append(f"- prova anno per anno su titoli simili: riusciti in 2 settimane {p['ok'] / p['n'] * 100:.0f}% (solito {p['base'] * 100:.0f}%)")
        r.append("")
        if mem["chiusi"]:
            r.append(f"Avvisi seguiti dal vivo: arrivati entro 3 mesi {sum(c['ok'] for c in mem['chiusi'])} su {len(mem['chiusi'])}.")
        r.append("Statistica sul passato, non una certezza. Non e' un consiglio di acquisto.")
        out.append("\n".join(r))
    return out
