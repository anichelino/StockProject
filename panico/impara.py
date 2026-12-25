"""Apprendimento: archivio dei prezzi che cresce, ricalcolo di episodi e probabilita'.

Gli ultimi 15 anni pesano 1, gli anni prima 0,25 (sia per i cali sia per il confronto "momento qualunque").
Ogni ora chiusa entra nell'archivio e le regole vengono ricalcolate con gli stessi criteri di sempre.
"""
import json, pathlib
import numpy as np
import pandas as pd
import motore as M
from motore import giorno
from titoli import CLASSE, E_CRYPTO, TUTTI, riferimento

VERSIONE = 3                     # da alzare quando cambiano titoli o criteri: forza il ricalcolo
ANNI, PESO_VECCHIO = 15, 0.25
PRUDENZA = 10                     # casi "medi di gruppo" aggiunti a ogni titolo: pochi casi = stima piu' cauta
MINP, MINEXTRA = 0.60, 0.05       # probabilita' minima e vantaggio minimo per mandare un avviso
INIZIO = {"MCD": "1969-01-01"}    # nel 1968 Yahoo ha un frazionamento non corretto (-50% finto)
COL = ["Open", "High", "Low", "Close", "Volume"]


def pesi(idx, oggi):
    lim = oggi - pd.DateOffset(years=ANNI)
    lim = lim if idx.tz is not None else lim.tz_localize(None)
    return np.where(idx >= lim, 1.0, PESO_VECCHIO)


# ---------------------------------------------------------------- archivio
def leggi(cart):
    """{(ticker, passo): tabella}, {ticker: date trimestrali}"""
    dati, utili = {}, {}
    for f in pathlib.Path(cart).glob("*.csv.gz"):
        t, tf = f.name[:-7].rsplit("_", 1)
        if tf == "utili":
            utili[t] = pd.to_datetime(pd.read_csv(f).iloc[:, 0], utc=True).dt.tz_convert("America/New_York").tolist()
            continue
        d = pd.read_csv(f)
        i = d.pop("t")
        if tf == "1d":
            d.index = pd.to_datetime(i)
        else:
            d.index = pd.to_datetime(i, unit="s", utc=True)
            if t not in E_CRYPTO:
                d.index = d.index.tz_convert("America/New_York")
        dati[t, tf] = d
    return dati, utili


def scrivi(cart, dati, utili):
    cart = pathlib.Path(cart)
    cart.mkdir(parents=True, exist_ok=True)
    for (t, tf), d in dati.items():
        x = d[COL].copy()
        k = x.index.strftime("%Y-%m-%d") if tf == "1d" else (x.index.tz_convert("UTC") - pd.Timestamp(0, tz="UTC")) // pd.Timedelta(seconds=1)
        x.insert(0, "t", k)
        x.to_csv(cart / f"{t}_{tf}.csv.gz", index=False, float_format="%.7g", compression=dict(method="gzip", mtime=0))
    for t, u in utili.items():
        pd.Series([str(z) for z in u], name="t").to_csv(cart / f"{t}_utili.csv.gz", index=False, compression=dict(method="gzip", mtime=0))


def unisci(vecchi, nuovi):
    """Aggiunge le barre nuove. Se c'e' stato un frazionamento, riporta i prezzi vecchi sulla nuova scala."""
    if vecchi is None or not len(vecchi):
        return nuovi
    com = vecchi.index.intersection(nuovi.index)
    if not len(com):
        return pd.concat([vecchi, nuovi]).sort_index() if nuovi.index[0] > vecchi.index[-1] else vecchi
    r = float((nuovi.Close.loc[com] / vecchi.Close.loc[com]).median())
    v = vecchi[vecchi.index < nuovi.index[0]]
    if abs(r - 1) > 0.02:
        v = v.astype(float)
        v[["Open", "High", "Low", "Close"]] *= r
        v["Volume"] /= r
    return pd.concat([v, nuovi[COL]])


# ---------------------------------------------------------------- episodi
def frazione(valori, pes):
    """Funzione g -> quota (pesata) di valori >= g."""
    o = np.argsort(valori)
    v, c = valori[o], np.r_[0, np.cumsum(pes[o])]
    return lambda g: float(1 - c[np.searchsorted(v, g, "left")] / c[-1])


def episodi_titolo(t, dati, utili, oggi):
    cr, out = t in E_CRYPTO, []
    g = dati[t, "1d"].loc[INIZIO.get(t):]
    u = utili.get(t) if CLASSE[t] == "azioni" else None
    for tf, regole in (M.REGOLE_CRYPTO if cr else M.REGOLE_AZIONI).items():
        d = dati[t, tf].loc[INIZIO.get(t) if tf == "1d" else None:]
        r = riferimento(t)
        rif = None
        if r is not None:
            rif = dati["^GSPC" if r == "SPY" and tf == "1d" else r, tf].Close
        ctx = M.Contesto(g, rif, u)
        C, n = d.Close.to_numpy(float), len(d)
        taglio, w = int(n * .7), pesi(d.index, oggi)
        su = []      # quota pesata di rialzi a ogni scadenza, partendo da una barra qualunque
        for _, h in SCADENZE[tf, cr]:
            z = C[h:] > C[:n - h]
            su.append((h, z, float(np.average(z, weights=w[:n - h]))))
        for cod, _, W, H, _, soglie in regole:
            mx, rr = M.base(C, H)
            wb = w[:n - H]
            sl = {False: slice(0, taglio - H), True: slice(taglio, None)}
            f50 = {k: frazione(mx[s], wb[s]) for k, s in sl.items()}
            med = {k: float(np.average(rr[s], weights=wb[s]) * 100) for k, s in sl.items()}
            pos = {k: float(np.average(rr[s] > 0, weights=wb[s])) for k, s in sl.items()}
            for X in soglie:
                for e in M.eventi(d, W, X, H):
                    parte = "prima" if e["i"] + H < taglio else "dopo" if e["i"] >= taglio else "bordo"
                    q = parte == "dopo"
                    e.update(t=t, cr=cr, cl=CLASSE[t], tf=tf, regola=cod, X=X, H=H, parte=parte, w=float(w[e["i"]]),
                             n50=f50[q](e["g50"]), nrit=med[q], npos=pos[q],
                             **ctx.valuta(e["inizio"], e["scatto"], e["calo"], tf == "1h"))
                    for j, (h, z, m) in enumerate(su):
                        e[f"su{j}"], e[f"nsu{j}"] = (float(z[e["i"]]) if e["i"] < n - h else None), m
                    e["panico"] = M.panico(e, CLASSE[t])
                    out.append(e)
    return out


def episodi(dati, utili, oggi):
    e = pd.DataFrame([x for t, *_ in TUTTI for x in episodi_titolo(t, dati, utili, oggi)])
    for c in ["rit"] + [f"su{j}" for j in range(4)]:
        e[c] = e[c].astype(float)
    return e


# ---------------------------------------------------------------- modello
# sulle crypto i cali piu' piccoli di cosi' sono rumore quotidiano
MINCRYPTO = {"1ora": 3, "5ore": 5, "1g": 5, "5g": 5, "1m": 5, "3m": 5}
# "Dopo quanto e' piu' in alto di adesso?": barre per ogni scadenza
SCADENZE = {("1h", False): (("1 ora", 1), ("1 giorno", 7), ("1 settimana", 35), ("1 mese", 147)),
            ("1h", True): (("1 ora", 1), ("1 giorno", 24), ("1 settimana", 168), ("1 mese", 720)),
            ("1d", False): (("1 giorno", 1), ("1 settimana", 5), ("1 mese", 21), ("3 mesi", 63)),
            ("1d", True): (("1 giorno", 1), ("1 settimana", 7), ("1 mese", 30), ("3 mesi", 90))}


def salite(k):
    """[scadenza, quota di volte piu' in alto che allo scatto, stessa quota in un momento qualunque]"""
    out = []
    for j, (nome, _) in enumerate(SCADENZE[k.tf.iloc[0], bool(k.cr.iloc[0])]):
        q = k[k[f"su{j}"].notna()]
        if len(q):
            out.append([nome, round(mw(q, f"su{j}"), 3), round(mw(q, f"nsu{j}"), 3)])
    return out


TAPPE = {False: (1, 2, 4, 7, 14, 21, 35), True: (1, 3, 6, 12, 24, 48, 72, 120)}     # ore dopo lo scatto


def fascia(ts, crypto):
    """Ora italiana in cui si chiude la barra. Azioni: ora di New York + 6 (vale tutto l'anno salvo poche settimane)."""
    ts = pd.Timestamp(ts)
    if crypto:
        return (ts + pd.Timedelta(hours=1)).tz_convert("Europe/Rome").strftime("%H:%M")
    l = ts.tz_convert("America/New_York")
    return (min(l + pd.Timedelta(hours=1), l.normalize() + pd.Timedelta(hours=16)) + pd.Timedelta(hours=6)).strftime("%H:%M")


def ora_per_ora(k, cr):
    """Per le regole in ore: quota con meta' recuperata dopo h ore, ed esiti divisi per ora del giorno."""
    H, b = int(k.H.iloc[0]), k.b50.astype(float)
    ore = {}
    for f, ok in zip((fascia(x, cr) for x in k.scatto), k.r50):
        o = ore.setdefault(f, [0, 0])
        o[0] += int(ok)
        o[1] += 1
    return dict(curva=[[h, round(float((b <= h).mean()), 3)] for h in TAPPE[cr] if h <= H], ore=dict(sorted(ore.items())))


def mw(k, c):
    return float(np.average(k[c].astype(float), weights=k.w)) if len(k) else float("nan")


def modello(e, oggi, solo_prima=False):
    """solo_prima=True: impara soltanto dal primo 70% (serve per la prova onesta)."""
    e = e[e.panico & e.completo].copy()
    e["ec"] = e.rit - e.nrit
    gruppi, regole = [], []
    pul = lambda d: {k: (None if isinstance(v, float) and not np.isfinite(v) else round(v, 4) if isinstance(v, float) else v) for k, v in d.items()}
    for (cl, cod, X), g in e.groupby(["cl", "regola", "X"]):
        cr = cl == "crypto"
        a, b = g[g.parte == "prima"], g[g.parte == "dopo"]
        R = lambda k: (mw(k, "r50") - mw(k, "n50")) * 100
        ok = len(a) >= 30 and R(a) >= 5 and mw(a, "ec") > 0
        if not solo_prima:
            ok = ok and len(b) >= 10 and R(b) > 0 and mw(b, "ec") > 0
        base = a if solo_prima else g
        if not len(base):
            continue
        gruppi.append(pul(dict(cl=cl, regola=cod, X=int(X), n=len(base), r50=mw(base, "r50"), n50=mw(base, "n50"), r100=mw(base, "r100"), ok=bool(ok))))
        for t, k in base.groupby("t"):
            nw = k.w.sum()
            p = (mw(k, "r50") * nw + PRUDENZA * mw(base, "r50")) / (nw + PRUDENZA)
            n50 = mw(k, "n50")
            rec = k[k.w == 1]
            regole.append(pul(dict(t=t, regola=cod, X=int(X), n=len(k), ok50=int(k.r50.sum()), ok100=int(k.r100.sum()),
                n15=len(rec), ok50_15=int(rec.r50.sum()), ok100_15=int(rec.r100.sum()), p50=float(p), norm50=n50,
                barre50=float(k.b50.astype(float).median()), peggio_med=float(k.peggio.median()), peggio=float(k.peggio.min()),
                attiva=bool(ok and p >= MINP and p - n50 >= MINEXTRA and len(rec) >= 5 and mw(k, "r50") > n50 and not (cr and X < MINCRYPTO[cod])), ok=bool(ok),
                salite=salite(k))))
            if k.tf.iloc[0] == "1h":
                regole[-1].update(ora_per_ora(k, bool(cr)))
    return dict(v=VERSIONE, creato=oggi.strftime("%Y-%m-%dT%H:%MZ"), gruppi=gruppi, regole=regole)


# ---------------------------------------------------------------- notte
# Azioni e materie prime: salto fra la chiusura (22:00) e l'apertura dopo (15:30). Crypto: dalle 22:00 alle 8:00 italiane.
# (codice, classe, segno, soglia %, trimestrale di mezzo: True/False/None = non conta). Vince la prima che combacia.
NOTTE = [("crypto_su", "crypto", 1, 5, None), ("crypto_giu", "crypto", -1, 5, None),
         ("azioni_giu_utili", "azioni", -1, 5, True), ("azioni_giu5", "azioni", -1, 5, False),
         ("azioni_su_utili", "azioni", 1, 5, True), ("azioni_su", "azioni", 1, 5, False), ("materie_su", "materie", 1, 5, None)]


def con_utili(giorno, date):
    """La trimestrale e' uscita quel giorno o la sera prima (venerdi' se e' lunedi')?"""
    g = pd.Timestamp(giorno).normalize()
    prima = [g, g - pd.Timedelta(days=1)] + ([g - pd.Timedelta(days=3)] if g.weekday() == 0 else [])
    return any(x in date for x in prima)


def regola_notte(classe, salto, utili):
    for cod, cl, segno, soglia, u in NOTTE:
        if cl == classe and salto * segno >= soglia and (u is None or u == bool(utili)):
            return cod
    return None


def notti(t, dati, utili, oggi):
    """Una riga per notte: variazione e dov'era il prezzo la sera, dopo una settimana e dopo un mese."""
    cl = CLASSE[t]
    if cl == "crypto":
        c = dati[t, "1h"].Close.copy()
        c.index = (c.index + pd.Timedelta(hours=1)).tz_convert("Europe/Rome")
        c = c[~c.index.duplicated()]
        m = c[c.index.hour == 8]
        sera = pd.DatetimeIndex([(z.tz_localize(None).normalize() - pd.Timedelta(hours=2)).tz_localize("Europe/Rome") for z in m.index])
        x = pd.DataFrame(dict(g=(m.to_numpy() / c.reindex(sera).to_numpy() - 1) * 100), index=m.index)
        for k, h in (("sera", 14), ("sett", 168), ("mese", 720)):
            x[k] = (c.reindex(m.index + pd.Timedelta(hours=h)).to_numpy() / m.to_numpy() - 1) * 100
        x["utili"] = False
        x.index = x.index.tz_localize(None).normalize()
    else:
        d = dati[t, "1d"].loc["1995":]
        O, C, n = d.Open.to_numpy(float), d.Close.to_numpy(float), len(d)
        x = pd.DataFrame(dict(g=np.r_[np.nan, O[1:] / C[:-1] - 1] * 100), index=d.index)
        for k, h in (("sera", 0), ("sett", 4), ("mese", 20)):
            x[k] = np.r_[C[h:] / O[:n - h] - 1, np.full(h, np.nan)] * 100
        date = {giorno(u) for u in utili.get(t, [])} if cl == "azioni" else set()
        x["utili"] = [con_utili(a, date) for a in x.index]
    x["w"] = pesi(x.index, oggi.tz_localize(None) if x.index.tz is None and oggi.tz is None else oggi)
    x["t"], x["cl"] = t, cl
    x["regola"] = [regola_notte(cl, g, u) if np.isfinite(g) else None for g, u in zip(x.g, x.utili)]
    return x


def modello_notte(dati, utili, oggi):
    r = pd.concat([notti(t, dati, utili, oggi) for t, *_ in TUTTI])
    out = {}
    for cod, cl, *_ in NOTTE:
        b, z = r[r.cl == cl], r[r.regola == cod]
        q = lambda d, k: round(float(np.average(d[k].dropna() > 0, weights=d.w[d[k].notna()])), 3)
        out[cod] = dict(n=len(z), esiti=[[s, q(z, k), q(b, k)] for s, k in (("la sera stessa", "sera"), ("dopo 1 settimana", "sett"), ("dopo 1 mese", "mese"))])
    return out


# ---------------------------------------------------------------- aggiornamento continuo
def aggiorna(cart, nuovi, nuove_date, ora):
    """Unisce le barre nuove all'archivio e ricalcola il modello. Ritorna il modello nuovo."""
    dati, utili = leggi(cart)
    prima = {k: len(d) for k, d in dati.items()}
    for k, d in nuovi.items():
        dati[k] = unisci(dati.get(k), d)
    for k, n in prima.items():
        if len(dati[k]) < n - 5:
            raise ValueError(f"archivio {k} accorciato da {n} a {len(dati[k])}: non salvo")
    for t, u in nuove_date.items():       # le date future sono stime: si tengono solo quelle ormai passate
        lim = ora - pd.Timedelta(days=7)
        utili[t] = sorted({x for x in utili.get(t, []) if x < lim} | {pd.Timestamp(x) for x in u})
    m = modello(episodi(dati, utili, ora), ora)
    m["notte"] = modello_notte(dati, utili, ora)
    if sum(r["attiva"] for r in m["regole"]) < 15:
        raise ValueError("troppe poche regole attive: tengo il modello precedente")
    scrivi(cart, dati, utili)
    (pathlib.Path(cart) / "modello.json").write_text(json.dumps(m))
    return m
