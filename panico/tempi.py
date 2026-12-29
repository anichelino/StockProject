"""Per ogni titolo: dopo un calo di X% in giorni o mesi, quanto tempo serve perche' +3% e +10% diventino quasi certi?

Barre giornaliere, tutto lo storico; gli ultimi 15 anni pesano 4 volte i precedenti. Segnale: il giorno in cui la chiusura arriva
a -X% dal massimo degli ultimi W giorni. Il tempo parte dall'apertura dopo; "toccare" = il massimo del giorno ci arriva.
"Quasi certo" = arrivato in almeno 97 casi su 100 (contando anche quelli ancora in corso). Fra le combinazioni di W e X
si tiene la piu' rapida. Siccome scegliere la migliore illude un po', le quote sono corrette verso quelle del gruppo
(azioni, crypto, materie prime) e la prova anno per anno dice quanto reggono davvero (PROVA).
Stesso codice per lo studio, per i conti di ogni notte (giornaliero.py) e per gli avvisi.
"""
import json, pathlib
import numpy as np
import pandas as pd

GUADAGNI = (3, 10)
# codice: (testo, sedute di borsa, giorni per le crypto)
FINESTRE = {"1s": ("1 settimana", 5, 7), "1m": ("1 mese", 21, 30), "3m": ("3 mesi", 63, 90), "6m": ("6 mesi", 126, 180), "1a": ("1 anno", 252, 365)}
CALI = (3, 5, 7, 10, 15, 20, 25, 30, 40, 50, 60)
SOGLIA, MIN_CASI, CORREZIONE = .97, 15, 30
ANNI, PESO_VECCHIO = 15, .25
# scala dei tempi: (testo, sedute di borsa, giorni per le crypto)
SCALA = [("1 giorno", 1, 1), ("2 giorni", 2, 2), ("3 giorni", 3, 3), ("1 settimana", 5, 7), ("2 settimane", 10, 14), ("3 settimane", 15, 21), ("1 mese", 21, 30), ("6 settimane", 31, 45), ("2 mesi", 42, 60),
         ("3 mesi", 63, 90), ("4 mesi", 84, 120), ("5 mesi", 105, 150), ("6 mesi", 126, 180), ("9 mesi", 189, 270), ("1 anno", 252, 365), ("1 anno e mezzo", 378, 545), ("2 anni", 504, 730),
         ("3 anni", 756, 1095), ("5 anni", 1260, 1825)]
TESTO = [s[0] for s in SCALA]
PASSI = {False: np.array([s[1] for s in SCALA]), True: np.array([s[2] for s in SCALA])}      # True = crypto
# avvisi: +3% per tutti i titoli che hanno un segnale; per i rialzi grandi ci sono gli avvisi di scatti.py
MAX_AVVISO = {3: 99, 10: -1}
RECENTE = "2012"


def pulisci(t, d):
    """Toglie i prezzi sbagliati: chiusure che saltano di oltre il 20% e il giorno dopo tornano al posto di prima."""
    d = d.dropna(subset=["Open", "High", "Low", "Close"])
    if t == "MCD":
        d = d.loc["1970":]      # prima Yahoo ha frazionamenti non corretti
    if t.endswith("-USD"):
        return d
    p, c, s = d.Close.shift(1), d.Close, d.Close.shift(-1)
    return d[~(((c / p - 1).abs() > .2) & ((s / p - 1).abs() < .05))]


def segnali(c, W, X):
    """Posizioni in cui la chiusura arriva a -X% dal massimo di W giorni, e il giorno prima non c'era."""
    giu = (c / c.rolling(W + 1, min_periods=min(W + 1, 22)).max() - 1).to_numpy() * 100 <= -X
    return np.flatnonzero(giu & ~np.r_[False, giu[:-1]])


def attesa(O, H, a, G):
    """Barre dall'apertura di a fino a toccare +G%, None se non e' ancora successo."""
    p, b, k = O[a] * (1 + G / 100), a, 32
    while b < len(H):
        s = np.flatnonzero(H[b:b + k] >= p)
        if len(s):
            return int(b + s[0] - a + 1)
        b, k = b + k, k * 2
    return None


def casi(t, d):
    """Tutti i casi, per ogni finestra, calo e guadagno; uno alla volta: finche' uno e' aperto non ne parte un altro."""
    cr, out, memo = t.endswith("-USD"), [], {}
    O, H, L = (d[k].to_numpy(float) for k in ("Open", "High", "Low"))
    n = len(d)
    for f, (_, ws, wc) in FINESTRE.items():
        for X in CALI:
            s = segnali(d.Close, wc if cr else ws, X)
            for G in GUADAGNI:
                libero = -1
                for i in s:
                    a = i + 1
                    if a >= n or i < libero:
                        continue
                    if (a, G) not in memo:
                        k = attesa(O, H, a, G)
                        memo[a, G] = k, (L[a:a + k if k else n].min() / O[a] - 1) * 100
                    k, giu = memo[a, G]
                    libero = a + k - 1 if k else n
                    out.append((t, f, X, G, d.index[i], np.inf if k is None else k, n - a, giu))
    return pd.DataFrame(out, columns=["t", "f", "X", "G", "scatto", "k", "visti", "sotto"])


def arrivati(k, visti, w, passi):
    """Quota pesata di casi arrivati entro ogni passo; i casi in corso contano finche' si vedono (Kaplan-Meier)."""
    t, w = np.where(np.isfinite(k), k, visti), np.asarray(w, float)
    o = np.argsort(t, kind="stable")
    t, h, w = t[o], np.isfinite(k)[o], w[o]
    u, prima = np.unique(t, return_index=True)
    rischio = w[::-1].cumsum()[::-1][prima]
    S = np.r_[1., np.cumprod(1 - np.add.reduceat(w * h, prima) / rischio)]
    return 1 - S[np.searchsorted(u, passi, side="right")]


def studio(E, gruppo, oggi):
    """Una riga per (titolo, finestra, calo, guadagno): casi e quota arrivata a ogni passo, gia' corretta verso il gruppo."""
    E = E.assign(gr=E.t.map(gruppo), w=np.where(E.scatto >= oggi - pd.DateOffset(years=ANNI), 1., PESO_VECCHIO))
    f = lambda g, cr: arrivati(g.k.to_numpy(), g.visti.to_numpy(), g.w.to_numpy(), PASSI[cr])
    pr = {k: f(g, k[0] == "crypto") for k, g in E.groupby(["gr", "f", "X", "G"])}
    out = []
    for (gr, t, fi, X, G), g in E.groupby(["gr", "t", "f", "X", "G"]):
        w = g.w.sum()
        q = (f(g, gr == "crypto") * w + pr[gr, fi, X, G] * CORREZIONE) / (w + CORREZIONE)
        ok = np.flatnonzero(q >= SOGLIA - 1e-9)
        out.append((gr, t, fi, X, G, len(g), q, int(ok[0]) if len(ok) else 99))
    return pd.DataFrame(out, columns=["gr", "t", "f", "X", "G", "n", "q", "passo"])


def migliori(S):
    """Per ogni titolo e guadagno la combinazione col tempo quasi certo piu' corto; a parita', il calo piu' piccolo."""
    S = S[(S.n >= MIN_CASI) & (S.passo < 99)]
    return S.assign(o=S.f.map(list(FINESTRE).index)).sort_values(["passo", "X", "o"]).groupby(["t", "G"]).head(1)


def primo_passo(q, p):
    ok = np.flatnonzero(q >= p - 1e-9)
    return int(ok[0]) if len(ok) else None


def riassunto(D, gruppo, oggi):
    """D: {titolo: barre a giorni}. Per ogni titolo: segnale migliore per +3% e +10%, tabella completa e casi con le date."""
    D = {t: pulisci(t, d) for t, d in D.items()}
    E = pd.concat([casi(t, d) for t, d in D.items()], ignore_index=True)
    S = studio(E, gruppo, oggi)
    B = {(q.t, q.G): q for q in migliori(S).itertuples()}
    per, tab = dict(list(E.groupby(["t", "G", "f", "X"]))), {(q.t, q.G, q.f, q.X): q for q in S.itertuples()}
    q1, gg = lambda v: round(float(v), 1), lambda x: str(x.date())
    out = {}
    for t, d in D.items():
        cr = t.endswith("-USD")
        r = dict(gr=gruppo[t], dal=gg(d.index[0]), g={}, tab={}, casi={})
        O, Hi, c = d.Open.to_numpy(float), d.High.to_numpy(float), d.Close
        r["ora"] = {f: q1((c.iloc[-1] / c.iloc[-(wc if cr else ws) - 1:].max() - 1) * 100) for f, (_, ws, wc) in FINESTRE.items()}
        for G in GUADAGNI:
            r["tab"][G] = {f: [[None if (z := tab.get((t, G, f, X))) is None or z.n < MIN_CASI or z.passo == 99 else z.passo, 0 if z is None else z.n] for X in CALI] for f in FINESTRE}
            b = B.get((t, G))
            if b is None:
                r["g"][G] = None
                continue
            g, H, W = per[t, G, b.f, b.X], int(PASSI[cr][b.passo]), FINESTRE[b.f][2 if cr else 1]
            v = g[g.visti >= H]
            rec = v[v.scatto >= RECENTE]
            arr = g[np.isfinite(g.k)]
            r["g"][G] = dict(f=b.f, X=b.X, passo=b.passo, H=H, n=len(v), ok=int((v.k <= H).sum()), rec_n=len(rec), rec_ok=int((rec.k <= H).sum()), tipico=int(g.k.median()), p80=primo_passo(b.q, .8), p90=primo_passo(b.q, .9),
                             lungo=int(arr.k.max()), aperti=[[gg(x.scatto), int(x.visti)] for x in g[~np.isfinite(g.k)].itertuples()], qual=round(float((np.lib.stride_tricks.sliding_window_view(Hi, H).max(axis=1) >= O[:len(O) - H + 1] * (1 + G / 100)).mean()), 3),
                             sotto=q1(g.sotto.median()), sotto10=q1(g.sotto.quantile(.1)), peggio=q1(g.sotto.min()), avviso=int(b.passo <= MAX_AVVISO[G]))
            righe = []
            for x in g.itertuples():
                i = d.index.get_loc(x.scatto)
                j = max(0, i - W) + int(np.argmax(c.iloc[max(0, i - W):i + 1].to_numpy()))
                fatto = np.isfinite(x.k)
                righe.append([gg(d.index[j]), gg(x.scatto), q1((c.iloc[i] / c.iloc[j] - 1) * 100), gg(d.index[i + int(x.k)]) if fatto else None, int(x.k) if fatto else None, q1(x.sotto)])
            r["casi"][G] = righe[::-1]
        out[t] = r
    return out


# ---------------------------------------------------------------- dal vivo
def solo_segnali(titoli):
    """La parte che serve agli avvisi: {titolo: {guadagno: numeri}}"""
    return {t: {G: x for G, x in r["g"].items() if x and x["avviso"]} for t, r in titoli.items()}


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
        # il prezzo di partenza si rilegge ogni volta: cosi' un frazionamento non lo falsa
        s = np.flatnonzero(z.High.to_numpy(float) >= float(z.Open.iloc[0]) * (1 + c["G"] / 100))
        if len(s):
            mem["chiusi"].append(dict(c, ok=True, giorni=int(s[0]) + 1, chiuso=str(z.index[s[0]].date())))
        elif len(z) == c["H"]:
            mem["chiusi"].append(dict(c, ok=False, giorni=None, chiuso=str(z.index[-1].date())))
        else:
            restano.append(c)
    mem["aperti"] = restano


def nuovi(mem, barre, segn):
    """Segnali scattati all'ultima chiusura. barre: {titolo: barre chiuse}"""
    out = []
    for t, d in barre.items():
        for G, s in segn.get(t, {}).items():
            G, W = int(G), FINESTRE[s["f"]][2 if t.endswith("-USD") else 1]
            if len(d) <= W or any(c["t"] == t and c["G"] == G for c in mem["aperti"]):
                continue
            p = segnali(d.Close, W, s["X"])
            if not len(p) or p[-1] != len(d) - 1:
                continue
            x = d.Close.iloc[-W - 1:]
            c = dict(t=t, G=G, H=s["H"], inizio=str(x.idxmax().date()), scatto=str(d.index[-1].date()), calo=round((float(x.iloc[-1]) / float(x.max()) - 1) * 100, 1), prezzo=float(x.iloc[-1]))
            mem["aperti"].append(c)
            out.append(dict(c, s=s))
    return out


def giorni(n, cr):
    n = n if cr else round(n * 7 / 5) if n >= 5 else n       # da sedute a giorni di calendario
    return "1 giorno" if n == 1 else f"{n} giorni"


def testi(n, prova, mem, nome, soldi, per_messaggio=5):
    """Un messaggio ogni 5 titoli; +3% e +10% dello stesso titolo stanno insieme."""
    out, tit = [], list(dict.fromkeys(c["t"] for c in n))
    dt = lambda s: f"{s[8:10]}/{s[5:7]}"
    for k in range(0, len(tit), per_messaggio):
        r = ["\U0001F553 RISALITA DEL 3% QUASI CERTA NEL TEMPO"]
        for t in tit[k:k + per_messaggio]:
            cr = t.endswith("-USD")
            for c in [c for c in n if c["t"] == t]:
                s, G = c["s"], c["G"]
                gg = (pd.Timestamp(c["scatto"]) - pd.Timestamp(c["inizio"])).days
                r += ["", f"▶ {nome(t)}: sceso del {abs(c['calo']):.0f}% in {gg} giorni. Ora {soldi(c['prezzo'])}.",
                      f"\U0001F4C8 DI QUANTO: +{G}%, cioe' {soldi(c['prezzo'] * (1 + G / 100))}",
                      f"⏱ IN QUANTO TEMPO: di solito {giorni(s['tipico'], cr)}, 8 volte su 10 entro {TESTO[s['p80']]}, quasi sempre entro {TESTO[s['passo']]}",
                      f"Casi simili (almeno -{s['X']}% in {FINESTRE[s['f']][0]}): {s['ok']} riusciti su {s['n']}" + (f", dal {RECENTE} {s['rec_ok']} su {s['rec_n']}" if s["rec_n"] else f", nessuno dal {RECENTE}") + f". Partendo da un giorno qualunque: {s['qual'] * 100:.0f} su 100.",
                      f"⚠ Prima e' sceso di solito di un altro {abs(s['sotto']):.0f}%, in un caso su 10 di oltre il {abs(s['sotto10']):.0f}%"]
        r.append("")
        for G in GUADAGNI:
            if any(c["G"] == G and c["t"] in tit[k:k + per_messaggio] for c in n):
                p = prova[str(G)]
                r.append(f"Prova anno per anno per il +{G}%: il tempo \"quasi sempre\" e' bastato {p['ok']} volte su {p['n']} ({p['ok'] / p['n'] * 100:.0f}%).")
        v = mem["chiusi"]
        if v:
            r.append(f"Avvisi seguiti dal vivo: {sum(c['ok'] for c in v)} riusciti su {len(v)}.")
        r.append("Statistica sul passato, non una certezza. Non e' un consiglio di acquisto.")
        out.append("\n".join(r))
    return out
