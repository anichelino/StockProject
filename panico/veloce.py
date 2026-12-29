"""Rimbalzi veloci: dopo un crollo di poche ore il prezzo tocca +3% entro poche ore?

Lo stesso codice serve allo studio sul passato (studio_veloci.py) e agli avvisi dal vivo.
Crypto: barre da 15 minuti di Binance. Azioni: barre orarie di Yahoo, solo se nelle stesse ore scende anche l'S&P 500.
"Toccare" vuol dire che il massimo della barra arriva a +3% dal prezzo di quando parte l'avviso.
Ogni avviso viene seguito e il suo esito si aggiunge alle statistiche (archivio/veloci.json).
"""
import json, pathlib, time
import numpy as np
import pandas as pd
import requests
import yfinance as yf
import motore as M

G = 3.0
# codice: (classe, etichetta, barre finestra, calo %, barre orizzonte, barre di ritardo, barre per ora). Prima le piu' forti.
REGOLE = {"c15": ("crypto", "5 ore", 20, 15, 96, 1, 4), "c20": ("crypto", "24 ore", 96, 20, 96, 1, 4),
          "c10": ("crypto", "5 ore", 20, 10, 96, 1, 4), "a10": ("azioni", "5 ore di borsa", 5, 10, 7, 0, 1)}
TAPPE = {"crypto": (1, 3, 6, 12, 24), "azioni": (1, 3, 7)}
TAPPE10 = (24, 168, 720)       # crypto, +10%: ore
SPY_GIU = -1.0
QUARTO = pd.Timedelta(minutes=15)
NY = "America/New_York"


def fine_barra(ts, classe):
    if classe == "crypto":
        return ts + QUARTO
    l = ts.tz_convert(NY)
    return min(l + pd.Timedelta(hours=1), l.normalize() + pd.Timedelta(hours=16)).tz_convert("UTC")


def scatti(d, cod, spy=None):
    """Barre in cui scatta la regola, e barra del massimo di partenza."""
    cl, _, W, X, *_ = REGOLE[cod]
    ii, pp = M.scatti(d.Close.to_numpy(float), W, X)
    if cl == "azioni" and len(ii):
        s = ((spy / spy.shift(W) - 1) * 100).reindex(d.index).to_numpy()
        k = s[ii] <= SPY_GIU
        ii, pp = ii[k], pp[k]
    return ii, pp


def casi(t, d, cod, spy=None):
    """Tutti i casi passati, uno alla volta: finche' un caso e' aperto non ne parte un altro."""
    cl, _, _, _, H, rit, perora = REGOLE[cod]
    C, O, Hi, L = (d[k].to_numpy(float) for k in ("Close", "Open", "High", "Low"))
    T, n, out, libero = d.index, len(C), [], -1
    for i, q in zip(*scatti(d, cod, spy)):
        a = i + 1 + rit
        if i <= libero or a + H > n or (cl == "crypto" and T[a] - T[i] > pd.Timedelta(hours=1)):
            continue
        p = O[a]
        s = np.flatnonzero(Hi[a:a + H] >= p * (1 + G / 100))
        j = s[0] if len(s) else H - 1
        dieci = None
        if cl == "crypto" and a + TAPPE10[-1] * perora <= n:
            z = np.flatnonzero(Hi[a:a + TAPPE10[-1] * perora] >= p * 1.1)
            dieci = (z[0] + 1) / perora if len(z) else 9999.0
        out.append(dict(t=t, regola=cod, inizio=fine_barra(T[q], cl), scatto=fine_barra(T[i], cl), calo=(C[i] / C[q] - 1) * 100, da=p, ok=bool(len(s)),
                        ore=(j + 1) / perora, tocco=fine_barra(T[a + j], cl) if len(s) else None, sotto=(L[a:a + j + 1].min() / p - 1) * 100,
                        fine=G if len(s) else (C[a + H - 1] / p - 1) * 100, dieci=dieci))
        libero = a + j
    return out


# ---------------------------------------------------------------- dal vivo
def scarica(cripto, azioni, ora):
    """{ticker: barre, l'ultima puo' essere ancora aperta}, chiusure dell'S&P 500"""
    out, spy = {}, None
    for t in cripto:
        for k in range(2):
            try:
                r = requests.get("https://data-api.binance.vision/api/v3/klines", timeout=20, params=dict(symbol=t.replace("-USD", "USDT"), interval="15m", limit=400))
                r.raise_for_status()
                d = pd.DataFrame([x[:5] for x in r.json()], columns=["t", "Open", "High", "Low", "Close"]).astype(float)
                d.index = pd.to_datetime(d.pop("t"), unit="ms", utc=True)
                out[t] = d
                break
            except requests.RequestException as x:
                print(f"15 minuti {t}: {type(x).__name__}")
                time.sleep(1)
    ny = ora.tz_convert(NY)
    if ny.weekday() < 5 and 10.4 <= ny.hour + ny.minute / 60 < 17:
        x = yf.download(azioni + ["SPY"], period="10d", interval="1h", group_by="ticker", auto_adjust=False, progress=False, threads=True)
        for t in azioni + ["SPY"]:
            try:
                d = x[t][["Open", "High", "Low", "Close"]].dropna()
                if t == "SPY" and not len(d):       # senza S&P 500 salterebbero tutte le azioni: riprova
                    d = yf.Ticker(t).history(period="10d", interval="1h", auto_adjust=False)[["Open", "High", "Low", "Close"]].dropna()
                h = d.index.tz_convert(NY)
                d = d[(h.hour * 60 + h.minute >= 570) & (h.hour < 16)]      # solo barre della seduta
            except KeyError:
                continue
            if len(d) > 10:
                out[t] = d
        spy = out.pop("SPY").Close if "SPY" in out else None
        if spy is None:
            print("S&P 500 assente: rimbalzi veloci delle azioni saltati")
            out = {t: d for t, d in out.items() if t in cripto}
    return out, spy


def leggi(f):
    f = pathlib.Path(f)
    return json.loads(f.read_text()) if f.exists() else dict(aperti=[], chiusi=[])


def segui(mem, barre, ora):
    """Chiude i casi che hanno toccato +3% o che sono scaduti."""
    restano = []
    for c in mem["aperti"]:
        cl, *_, H, _, perora = REGOLE[c["regola"]]
        d, quando = barre.get(c["t"]), pd.Timestamp(c["quando"])
        if d is None:
            if ora - quando > pd.Timedelta(days=9):       # dati mai piu' arrivati: il caso non conta
                continue
            restano.append(c)
            continue
        z = d[d.index >= quando].iloc[:H]      # dalla prima barra iniziata dopo l'avviso
        s = np.flatnonzero(z.High.to_numpy(float) >= c["da"] * (1 + G / 100))
        if len(s):
            mem["chiusi"].append(dict(c, ok=True, ore=(int(s[0]) + 1) / perora, tocco=min(fine_barra(z.index[s[0]], cl), ora).isoformat(), chiuso=min(fine_barra(z.index[s[0]], cl), ora).isoformat()))
        elif len(z) == H and fine_barra(z.index[-1], cl) <= ora:
            mem["chiusi"].append(dict(c, ok=False, ore=None, tocco=None, chiuso=fine_barra(z.index[-1], cl).isoformat()))
        else:
            restano.append(c)
    mem["aperti"] = restano


def nuovi(mem, barre, spy, ora):
    """Regole appena scattate e non gia' aperte. Le segna in memoria e ritorna un solo avviso per titolo."""
    out = {}
    for cod, (cl, _, W, X, *_) in REGOLE.items():
        for t, d in barre.items():
            if t.endswith("-USD") != (cl == "crypto") or any(c["t"] == t and c["regola"] == cod for c in mem["aperti"]):
                continue
            ch = d[[fine_barra(x, cl) <= ora for x in d.index]]
            if len(ch) <= W + 1:
                continue
            ii, pp = scatti(ch, cod, spy)
            if not len(ii):
                continue
            i, q = int(ii[-1]), int(pp[-1])
            scatto = fine_barra(ch.index[i], cl)
            if ora - scatto > pd.Timedelta(minutes=50):
                continue
            # scattata mentre il caso precedente era ancora in corso: e' lo stesso crollo
            if any(c["t"] == t and c["regola"] == cod and pd.Timestamp(c["chiuso"]) >= scatto for c in mem["chiusi"]):
                continue
            p, p0 = float(d.Close.iloc[-1]), float(ch.Close.iloc[i])
            if p >= p0 * (1 + G / 100):         # il rimbalzo e' gia' avvenuto: avviso inutile
                continue
            c = dict(t=t, regola=cod, inizio=fine_barra(ch.index[q], cl).isoformat(), scatto=scatto.isoformat(), quando=ora.isoformat(),
                     calo=round((p0 / float(ch.Close.iloc[q]) - 1) * 100, 1), da=p)
            forti = list(REGOLE)[:list(REGOLE).index(cod)]
            coperto = any(a["t"] == t and a["regola"] in forti for a in mem["aperti"])       # c'e' gia' un avviso piu' forte
            mem["aperti"].append(c)
            if not coperto:
                out[t] = c
    return list(out.values())


def conta(stat, mem, cod):
    """Casi del passato piu' quelli seguiti dal vivo: (n, riusciti, {ore: riusciti entro})"""
    v = [c for c in mem["chiusi"] if c["regola"] == cod]
    return (stat["n"] + len(v), stat["ok"] + sum(c["ok"] for c in v),
            {int(h): k + sum(c["ok"] and c["ore"] <= int(h) for c in v) for h, k in stat["entro"].items()}, len(v), sum(c["ok"] for c in v))


def testo(c, stat, mem, nome, soldi, fuso="Europe/Rome"):
    cl, fin, _, X, *_ = REGOLE[c["regola"]]
    s = stat[c["regola"]]
    n, ok, entro, nv, okv = conta(s, mem, c["regola"])
    q = lambda x: pd.Timestamp(x).tz_convert(fuso).strftime("%d/%m %H:%M")
    di = "" if cl == "crypto" else " di borsa"
    r = [f"⚡ POSSIBILE RIMBALZO VELOCE - {nome}", f"Crollo {c['calo']:.1f}% entro {fin}, dal {q(c['inizio'])} al {q(c['scatto'])} (ora italiana).",
         f"Prezzo adesso {soldi(c['da'])}. +3% = {soldi(c['da'] * 1.03)}", "",
         f"Dopo crolli cosi' (almeno {X}%{'' if cl == 'crypto' else ', con il mercato in calo'}) il prezzo ha toccato +3%:"]
    r += [f"- entro {h} {'ora' if h == 1 else 'ore'}{di}: {k / n * 100:.0f}%" for h, k in entro.items()]
    r.append(f"In tutto {ok} casi su {n} {s['dal']}; {s['rec_nome']} {s['rec_ok']} su {s['rec_n']}. In un momento qualunque: {s['norm'] * 100:.0f}%.")
    if "dieci" in s:
        x = s["dieci"]
        r.append("+10%: " + ", ".join(f"entro {e} {x['entro'][h] / x['n'] * 100:.0f}% ({x['norm'][h] * 100:.0f}%)" for h, e in (("24", "1 giorno"), ("168", "1 settimana"), ("720", "1 mese"))) + ". Tra parentesi, di solito.")
    if nv:
        r.append(f"Avvisi seguiti dal vivo: {okv} riusciti su {nv}.")
    r += ["", f"Il rischio: prima del +3% e' sceso di un altro {abs(s['sotto']):.1f}% (tipico), oltre il {abs(s['sotto10']):.0f}% in un caso su 10. "
          f"Quando il rimbalzo non e' arrivato, alla fine era a {s['persi']:+.0f}% (tipico).", "Statistica sul passato: quasi sicuro non vuol dire sicuro. Non e' un consiglio di acquisto."]
    return "\n".join(r)
