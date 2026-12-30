"""Una volta al giorno: salva i prezzi nuovi e rifa' i dati della dashboard. Gira su GitHub Actions (memoria.yml).

  python panico/giornaliero.py ARCHIVIO STORICO

ARCHIVIO: ramo panico-dati (27 titoli, prezzi a giorni e a ore, modello). Qui si legge soltanto.
STORICO: ramo panico-storico, che questo programma aggiorna:
  azioni/      32 azioni USA + S&P 500, a giorni dal 1962 (dove esistono) e a ore da febbraio 2024
  crypto/      5 crypto a 15 minuti dal 2017, un file per anno (cosi' ogni giorno cambia solo l'ultimo)
  dashboard/   i json della dashboard, ricalcolati con tutti i dati fino a oggi
  diario.csv   una riga al giorno: cosa e' entrato
Gli avvisi contano gia' da soli gli esiti dal vivo (archivio/veloci.json, archivio/sedute.json); da qui prendono solo
i numeri delle risalite notturne, una volta al giorno (avvisi.py, risalite_nuove).
"""
import json, pathlib, sys, time
import numpy as np
import pandas as pd
import requests
import yfinance as yf
sys.path.insert(0, str(pathlib.Path(__file__).parent))
import avvisi as A
import impara as I
import lampo as LA
import lunghi as LU
import motore as M
import notizie as NO
import politica as PO
import bolle as BO
import spiega
import scatti as SC
import sedute as SE
import tempi as T
import veloce as V
from titoli import AZIONI, CLASSE, E_CRYPTO, TUTTI

QUI = pathlib.Path(__file__).parent
AZ = json.loads((QUI / "rimbalzo.json").read_text())["azioni"]
TUTTI_T = [t for t, *_ in TUTTI]
NOMI = {**A.NOME, **A.NOMI_USA}
q1 = lambda v: None if v is None or pd.isna(v) else round(float(v), 1)
giorno = lambda x: None if x is None or pd.isna(x) else str(x.date())
minuti = lambda x: None if x is None or pd.isna(x) else int(x.timestamp() // 60)


# ---------------------------------------------------------------- prezzi
def yahoo(tick, periodo, passo):
    x = yf.download(tick, period=periodo, interval=passo, group_by="ticker", auto_adjust=False, progress=False, threads=True)
    out = {}
    for t in tick:
        d = x[t][I.COL].dropna(subset=I.COL[:4]) if t in x.columns.get_level_values(0) else pd.DataFrame()
        for _ in range(3):          # Yahoo a volte salta un titolo
            if len(d):
                break
            time.sleep(3)
            d = yf.Ticker(t).history(period=periodo, interval=passo, auto_adjust=False)
            d = d[I.COL].dropna(subset=I.COL[:4]) if len(d) else d
        if not len(d):
            print(f"{t} {passo}: nessun dato, riprendo domani")
            continue
        d.index = d.index.tz_localize(None).normalize() if passo == "1d" and d.index.tz is not None else d.index
        out[t, passo] = d
    return out


def chiuse(dati, ora):
    for k, d in dati.items():
        while len(d) and A.chiusura(d.index[-1], k[1], False) > ora:
            d = d.iloc[:-1]
        dati[k] = d
    return dati


def azioni(cart, ora):
    dati, _ = I.leggi(cart)
    nuove = 0
    # due mesi a ore e due anni a giorni: se il programma salta dei giorni, al giro dopo li recupera
    for k, d in chiuse({**yahoo(AZ + ["^GSPC"], "2y", "1d"), **yahoo(AZ + ["SPY"], "60d", "1h")}, ora).items():
        v = dati.get(k)
        if v is None:
            raise ValueError(f"manca lo storico di {k}")
        u = I.unisci(v, d)
        if len(u) < len(v) - 5 or u.index[-1] < v.index[-1]:
            print(f"{k}: dati nuovi incompleti ({len(v)} -> {len(u)}), tengo i vecchi")
            continue
        nuove += int((u.index > v.index[-1]).sum())
        dati[k] = u
    I.scrivi(cart, dati, {})
    return dati, nuove


def leggi15(cart, t):
    d = pd.concat([pd.read_csv(f) for f in sorted(cart.glob(f"{t}_15m_*.csv.gz"))])
    d.index = pd.to_datetime(d.pop("t"), unit="s", utc=True)
    return d


def scrivi15(cart, t, d, da_anno):
    cart.mkdir(parents=True, exist_ok=True)
    for anno, g in d.groupby(d.index.year):
        if anno < da_anno:
            continue
        x = g[I.COL].copy()
        x.insert(0, "t", (g.index - pd.Timestamp(0, tz="UTC")) // pd.Timedelta(seconds=1))
        x.to_csv(cart / f"{t}_15m_{anno}.csv.gz", index=False, float_format="%.7g", compression=dict(method="gzip", mtime=0))


def crypto(cart, ora):
    out, nuove = {}, 0
    for t in sorted(E_CRYPTO):
        v = leggi15(cart, t)
        da, righe = int(v.index[-1].timestamp() * 1000) + 1, []
        while True:
            for k in range(5):
                try:
                    r = requests.get("https://data-api.binance.vision/api/v3/klines", timeout=30, params=dict(symbol=t.replace("-USD", "USDT"), interval="15m", limit=1000, startTime=da))
                    r.raise_for_status()
                    break
                except requests.RequestException:
                    if k == 4:
                        raise
                    time.sleep(5)
            b = r.json()
            righe += [x[:6] for x in b if x[6] < ora.timestamp() * 1000]       # solo barre chiuse
            if len(b) < 1000:
                break
            da = b[-1][0] + 1
        if righe:
            n = pd.DataFrame(righe, columns=["t"] + I.COL).astype(float)
            n.index = pd.to_datetime(n.pop("t"), unit="ms", utc=True)
            scrivi15(cart, t, pd.concat([v, n]), int(v.index[-1].year))
            v, nuove = pd.concat([v, n]), nuove + len(n)
        out[t] = v
    return out, nuove


# ---------------------------------------------------------------- dashboard
def tocca(d, H, G=3):
    """Quota di momenti qualunque in cui il prezzo tocca +G% entro H barre."""
    O, Hi = d.Open.to_numpy(float), d.High.to_numpy(float)
    return float((pd.Series(Hi).rolling(H).max().to_numpy()[H - 1:] >= O[:len(O) - H + 1] * (1 + G / 100)).mean())


def fai_veloci(barre, spy):
    """barre: {ticker: tabella}, crypto a 15 minuti e azioni a ore"""
    vecchi, S, tutti = json.loads((QUI / "veloci.json").read_text()), {}, []
    fino = max(d.index[-1] for d in barre.values())
    dieci = {(t, h): tocca(d, h * 4, 10) for t, d in barre.items() if t in E_CRYPTO for h in V.TAPPE10}
    for cod, (cl, _, _, _, H, *_) in V.REGOLE.items():
        T = [t for t in barre if (t in E_CRYPTO) == (cl == "crypto")]
        e = pd.DataFrame([x for t in T for x in V.casi(t, barre[t], cod, spy)])
        nn = {t: tocca(barre[t], H) for t in set(e.t)}
        r = e[e.scatto >= ("2022" if cl == "crypto" else "2025-07")]
        S[cod] = dict(vecchi[cod], n=len(e), ok=int(e.ok.sum()), entro={str(h): int((e.ok & (e.ore <= h)).sum()) for h in V.TAPPE[cl]}, rec_n=len(r), rec_ok=int(r.ok.sum()),
                      norm=round(float(e.t.map(nn).mean()), 3), sotto=q1(e.sotto.median()), sotto10=q1(e.sotto.quantile(.1)), peggio=q1(e.sotto.min()), persi=q1(e[~e.ok].fine.median()),
                      ore=float(e[e.ok].ore.median()), giorni=int(e.scatto.dt.date.nunique()), prima_giu=round(float((e.sotto <= -3).mean()), 2),
                      anno=int((e.scatto >= fino - pd.DateOffset(years=1)).sum()))
        if cl == "crypto":      # +10%: solo i casi con 30 giorni di prezzi dopo
            z = e[e.dieci.notna()]
            zr = z[z.scatto >= "2022"]
            S[cod]["dieci"] = dict(n=len(z), entro={str(h): int((z.dieci <= h).sum()) for h in V.TAPPE10}, rec_n=len(zr), rec=int((zr.dieci <= V.TAPPE10[-1]).sum()),
                                   norm={str(h): round(float(np.mean([dieci[t, h] for t in z.t])), 3) for h in V.TAPPE10})
        tutti.append(e)
    e = pd.concat(tutti).sort_values("scatto", ascending=False)
    return dict(regole=S, casi=[[NOMI.get(x.t, x.t), x.regola, minuti(x.inizio), minuti(x.scatto), round(x.calo, 1), minuti(x.tocco), x.ore if x.ok else None, round(x.sotto, 1), round(x.fine, 1)] for x in e.itertuples()])


def fai_sedute(D, sp):
    vecchi = json.loads((QUI / "sedute.json").read_text())
    S, tutti = SE.riassunto(D, sp)
    # la controprova sulle 30 aziende deboli (deb, deb_n) resta quella dello studio
    return dict(regole={k: {**vecchi[k], **v} for k, v in S.items()},
                casi=[[NOMI.get(x["t"], x["t"]), x["regola"], giorno(x["inizio"]), giorno(x["scatto"]), round(x["calo"], 1), giorno(x["tocco"]),
                       x["sedute"] if x["ok"] else None if x["ok"] is None else 0, round(x["sotto"], 1), round(x["fine"], 1)] for x in tutti])


def fai_vix(cart, ora):
    """Indice della paura, a giorni dal 1990. Se Yahoo non risponde vale quello salvato."""
    f = cart / "^VIX_1d.csv.gz"
    v = I.leggi(cart)[0].get(("^VIX", "1d")) if f.exists() else None
    n = chiuse(yahoo(["^VIX"], "2y" if v is not None else "max", "1d"), ora).get(("^VIX", "1d"))
    if v is None and (n is None or len(n) < 8000):
        raise ValueError("storico del VIX non disponibile")
    # niente I.unisci: e' un indice, non ha frazionamenti
    v = n if v is None else v if n is None else pd.concat([v[v.index < n.index[0]], n])
    I.scrivi(cart, {("^VIX", "1d"): v}, {})
    return v.Close


def tutti_i_giorni(D, archivio, ora):
    """Barre a giorni di 32 azioni, 5 crypto e 6 materie prime, e il gruppo di ognuna."""
    dati, _ = I.leggi(archivio)
    altri = {t: dati[t, "1d"] for t in TUTTI_T if CLASSE[t] != "azioni"}
    # la barra di oggi delle crypto non e' ancora finita
    altri = {t: d[d.index + pd.Timedelta(days=1) <= ora.tz_localize(None)] if t in E_CRYPTO else d for t, d in altri.items()}
    return {**D, **altri}, {**{t: "azioni" for t in D}, **{t: CLASSE[t] for t in altri}}


def fai_scatti(D, gruppo, vix, ora):
    """Risalite importanti in poco tempo: quanto e in quanto tempo deve scendere prima, titolo per titolo."""
    r, durata = SC.riassunto(D, gruppo, vix, ora.tz_localize(None))
    base = json.loads((QUI / "scatti.json").read_text())
    return dict(prova=base["prova"], durata=durata, fasce_calo=SC.FASCE_CALO, fasce_durata=[f[0] for f in SC.FASCE_DURATA], tappe=[t[0] for t in SC.TAPPE], finestre={k: v[0] for k, v in SC.FINESTRE.items()}, livelli=SC.LIVELLI, tempi=[t[0] for t in SC.TEMPI],
                vix=[str(vix.index[-1].date()), round(float(vix.iloc[-1]), 1)], titoli={t: dict(nome=NOMI.get(t, t), **x) for t, x in r.items()})


def quarti(cart, tick, ora):
    """Azioni a 15 minuti. Yahoo da' solo gli ultimi 60 giorni: qui si conservano, cosi' lo storico si allunga ogni giorno."""
    cart.mkdir(parents=True, exist_ok=True)
    x, out = yf.download(tick, period="60d", interval="5m", group_by="ticker", auto_adjust=False, progress=False, threads=True), {}
    for t in tick:
        f = cart / f"{t}_15m.csv.gz"
        v = None
        if f.exists():
            v = pd.read_csv(f)
            v.index = pd.to_datetime(v.pop("t"), unit="s", utc=True)
        n = x[t][I.COL[:4]].dropna() if t in x.columns.get_level_values(0) else pd.DataFrame()
        if not len(n):
            try:
                n = yf.Ticker(t).history(period="60d", interval="5m", auto_adjust=False)[I.COL[:4]].dropna()
            except Exception as e:
                print(f"{t} 5 minuti: {type(e).__name__}")
        if len(n):
            n = LA.in_quarti(n.tz_convert("UTC"))
            n = n[n.index + pd.Timedelta(minutes=15) <= ora]
        if len(n) and v is not None and len(com := v.index.intersection(n.index)):
            r = float((n.Close.loc[com] / v.Close.loc[com]).median())      # frazionamento: riporta i prezzi vecchi sulla nuova scala
            v = v * (r if abs(r - 1) > .02 else 1)
        z = n if v is None else v if not len(n) else pd.concat([v[v.index < n.index[0]], n])
        if not len(z):
            continue
        out[t] = z
        y = z.copy()
        y.insert(0, "t", (z.index - pd.Timestamp(0, tz="UTC")) // pd.Timedelta(seconds=1))
        y.to_csv(f, index=False, float_format="%.7g", compression=dict(method="gzip", mtime=0))
    return out


def importanti(cart, ora):
    """Storico a giorni e a ore delle grandi aziende che non sono fra i 43 titoli. La prima volta scarica tutto, poi aggiunge."""
    cart.mkdir(parents=True, exist_ok=True)
    dati, _ = I.leggi(cart)
    for passo, tutto, poco in (("1d", "max", "2y"), ("1h", "730d", "60d")):
        for periodo, T in ((tutto, [t for t in LA.NUOVE if (t, passo) not in dati]), (poco, [t for t in LA.NUOVE if (t, passo) in dati])):
            for k, d in (chiuse(yahoo(T, periodo, passo), ora) if T else {}).items():
                if k in dati:
                    u = I.unisci(dati[k], d)
                    if len(u) < len(dati[k]) - 5:
                        continue
                    d = u
                elif len(d) < 2000:
                    raise ValueError(f"{k}: storico incompleto, {len(d)} barre")
                dati[k] = d
    I.scrivi(cart, dati, {})
    return dati


def fai_lampo(giorni, ore, q15, ora, sp):
    """Crolli veloci dei titoli piu' importanti: di quanto risale e in quanto tempo."""
    r = LA.riassunto({t: T.pulisci(t, d) for t, d in giorni.items()}, ore, q15, lambda t: LA.NUOVE.get(t) or NOMI.get(t, t), ora, sp)
    if len(r["regole"]) != len(LA.REGOLE):
        raise ValueError(f"crolli veloci: {len(r['regole'])} regole su {len(LA.REGOLE)}")
    return r


def fai_tempi(D, gruppo, ora):
    """Tempo reale per +3% e +10%, titolo per titolo."""
    r = T.riassunto(D, gruppo, ora.tz_localize(None))
    base = json.loads((QUI / "tempi.json").read_text())
    return dict(prova=base["prova"], scala=T.TESTO, cali=T.CALI, finestre={k: v[0] for k, v in T.FINESTRE.items()}, titoli={t: dict(nome=NOMI.get(t, t), **x) for t, x in r.items()}, segnali=T.solo_segnali(r))


def fai_risalite(D, ora):
    """Brutta giornata e poi risalita nella notte, titolo ben sotto il massimo di un anno."""
    R = []
    for t, d in D.items():
        d = d.loc["1995":]
        O, C, n = d.Open.to_numpy(float), d.Close.to_numpy(float), len(d)
        x = pd.DataFrame(dict(t=t, d=d.index, giorno=np.r_[np.nan, C[:-1] / O[:-1] - 1] * 100, cc=np.r_[np.nan, np.nan, C[1:-1] / C[:-2] - 1] * 100, g=np.r_[np.nan, O[1:] / C[:-1] - 1] * 100,
                              sotto=((d.Close / d.Close.rolling(252, min_periods=120).max() - 1) * 100).shift(1).to_numpy()))
        x["w"] = I.pesi(d.index, ora.tz_localize(None))
        for k, h in (("sera", 0), ("sett", 4), ("mese", 20)):
            x[k] = np.r_[C[h:] / O[:n - h] - 1, np.full(h, np.nan)] * 100
        R.append(x)
    r = pd.concat(R, ignore_index=True)
    r = r[(r.g.abs() < 60) & r.sotto.notna()]
    r["fine"] = r.d >= "2017"
    r["gg"] = r[["cc", "giorno"]].min(axis=1)
    b = {k: r.groupby(["t", "fine"])[k].agg(lambda v: (v.dropna() > 0).mean()) for k in ("sera", "sett", "mese")}
    z = r[(r.gg <= -A.GIU) & (r.sotto <= -A.SOTTO) & (r.g >= min(A.SU))].sort_values("d", ascending=False, kind="stable")
    fasce = {}
    for cod, q in (("3", z[z.g < 5]), ("5", z[z.g >= 5])):
        es = []
        for nome, k in (("la sera stessa", "sera"), ("dopo 1 settimana", "sett"), ("dopo 1 mese", "mese")):
            v = q.dropna(subset=[k])
            nn = b[k].reindex(pd.MultiIndex.from_arrays([v.t, v.fine])).to_numpy()
            es.append([nome, round(float(np.average(v[k] > 0, weights=v.w)), 3), round(float(np.average(nn, weights=v.w)), 3)])
        fasce[cod] = dict(n=len(q), esiti=es)
    return dict(fasce=fasce, casi=[[NOMI.get(x.t, x.t), str(x.d.date()), q1(x.gg), q1(x.sotto), q1(x.g), q1(x.sera), q1(x.sett), q1(x.mese)] for x in z.itertuples()])


IPOTESI = [("Un'azione perde il 10% in un mese", "azioni", "1m", 10, "3 mesi"), ("Un'azione perde l'1% in un'ora", "azioni", "1ora", 1, "1 giorno"), ("Un'azione perde il 10% in 5 ore", "azioni", "5ore", 10, "5 giorni"),
           ("Una materia prima perde il 10% in un mese", "materie", "1m", 10, "3 mesi"), ("Una crypto perde il 5% in un'ora", "crypto", "1ora", 5, "1 giorno"),
           ("Una crypto perde il 10% in 5 ore", "crypto", "5ore", 10, "5 giorni"), ("Una crypto perde il 20% in un mese", "crypto", "1m", 20, "3 mesi")]


def fai_titoli(archivio, ora):
    """{nome file: contenuto} per i 27 titoli: riassunto, notti e ogni calo passato."""
    dati, utili = I.leggi(archivio)
    e = I.episodi(dati, utili, ora)
    mod = I.modello(e, ora)
    c, out = e[e.completo], {}
    r = lambda g: dict(n=len(g), r50=round(I.mw(g, "r50") * 100), n50=round(I.mw(g, "n50") * 100), r100=round(I.mw(g, "r100") * 100))
    g = c[(c.cl == "azioni") & (c.tf == "1d")]
    kr = ["t", "regola", "X", "n", "ok50", "ok100", "p50", "norm50", "barre50", "peggio_med", "peggio", "attiva"]
    out["riassunto"] = dict(
        titoli=[dict(t=t, n=n, c=k, cr=int(t in E_CRYPTO), cl=CLASSE[t], su={tf: [round(float(v) * 100) for v in e[(e.t == t) & (e.tf == tf)][[f"nsu{j}" for j in range(4)]].iloc[0]] for tf in ("1h", "1d")},
                     dal=str(dati[t, "1d"].index[0].date()), ore=str(dati[t, "1h"].index[0].date())) for t, n, k in TUTTI],
        ipotesi=[dict(t=tit, dopo=dopo, **r(c[(c.cl == cl) & (c.regola == reg) & (c.X == X)])) for tit, cl, reg, X, dopo in IPOTESI],
        filtri=dict(panico=r(g[g.panico]), utili=r(g[g.senza_utili == False]), solo=r(g[(g.mercato != True) & (g.senza_utili == True)])),
        nomi={cr: {cod: dict(nome=n, dopo=d, tf=tf) for tf, rr in R.items() for cod, n, _, _, d, _ in rr} for cr, R in ((0, M.REGOLE_AZIONI), (1, M.REGOLE_CRYPTO))},
        regole=[{k: x[k] for k in kr} for x in mod["regole"]])
    mn = lambda ts, tf, cr: None if ts is None or pd.isna(ts) else int(A.chiusura(ts, tf, cr).timestamp() // 60)
    for t, *_ in TUTTI:
        cr, ep = t in E_CRYPTO, {}
        w = dati[t, "1d"].Close.loc["1969" if t == "MCD" else None:].resample("W").last().dropna()
        for (reg, X), k in e[e.t == t].groupby(["regola", "X"]):
            ep[f"{reg}|{X}"] = [[mn(x.inizio, x.tf, cr), mn(x.scatto, x.tf, cr), mn(x.minimo, x.tf, cr), mn(x.t50, x.tf, cr), mn(x.t100, x.tf, cr), round(x.calo, 1), round(x.calo_max, 1), int(x.panico), int(x.completo),
                                 float(f"{x.p_inizio:.5g}"), float(f"{x.p_min:.5g}")] + ([None if pd.isna(x.b50) else int(x.b50), I.fascia(x.scatto, cr)] if x.tf == "1h" else [None, None])
                                + ["".join("-" if pd.isna(v) else str(int(v)) for v in (x.su0, x.su1, x.su2, x.su3))] for x in k.itertuples()]
        out[t] = dict(w=[[int(d.timestamp() // 86400), float(f"{v:.4g}")] for d, v in w.items()], ep=ep)
    z = pd.concat([I.notti(t, dati, utili, ora) for t, *_ in TUTTI])
    z = z[z.regola.notna()].sort_index()
    out["notte"] = dict(regole=I.modello_notte(dati, utili, ora), notti={t: [[str(d.date()), q1(x.g), q1(x.sera), q1(x.sett), q1(x.mese), int(x.utili)] for d, x in g.iterrows()][::-1] for t, g in z.groupby(z.t.to_numpy())})
    fino = max(d.index[-1] for (t, tf), d in dati.items() if tf == "1h")
    return out, fino


def controlla_json(nuovi, cart):
    """Meglio la dashboard di ieri che una sbagliata: i casi passati non possono sparire."""
    conta = {"scatti": lambda d: sum(c[0] for g in d["durata"].values() for r in g for c in r),
             "veloci": lambda d: len(d["casi"]), "sedute": lambda d: len(d["casi"]), "risalite": lambda d: len(d["casi"]), "tempi": lambda d: sum(n for t in d["titoli"].values() for g in t["tab"].values() for f in g.values() for _, n in f),
             "lampo": lambda d: sum(r["n"] for r in d["regole"].values()) if set(d["regole"]) == set(LA.REGOLE) else 0, "lunghi": lambda d: sum(t["n"] for t in d["titoli"].values()) if d["soglie"] == LU.SOGLIE else 0, "notte": lambda d: sum(map(len, d["notti"].values())),
             "riassunto": lambda d: sum(r["n"] for r in d["regole"])}
    for k, f in conta.items():
        p = cart / f"{k}.json"
        if p.exists() and f(nuovi[k]) < 0.97 * f(json.loads(p.read_text())):
            raise ValueError(f"{k}: {f(json.loads(p.read_text()))} casi ieri, {f(nuovi[k])} oggi. Non salvo.")


def politica(out, f, ita, nome, ora):
    """Le decisioni e le operazioni dei deputati degli ultimi mesi: si aggiungono a quelle gia' salvate."""
    v = json.loads(f.read_text()) if f.exists() else dict(decisioni=[], deputati=[], letti=[])
    n, _ = PO.raccogli()
    for x in v["decisioni"]:        # quelle rimaste in inglese
        x[5] = x[5] or ita(x[2])
    visti = [dict(tema=x[1], titolo=x[2], link=x[4], q=pd.Timestamp(x[0] * 60, unit="s", tz="UTC").isoformat()) for x in v["decisioni"]]
    for q in pd.date_range(ora - pd.Timedelta(days=6), ora, freq="30min"):
        for x in PO.scegli([x for x in n if x["quando"] <= q], visti, q):
            t = PO.corto(x["titolo"])
            v["decisioni"].append([int(x["quando"].timestamp() // 60), x["tema"], t, x["fonte"], x["link"], ita(t), PO.significato(x), [nome(k) for k in x["titoli"]]])
    v["decisioni"] = sorted(v["decisioni"], key=lambda x: -x[0])[:100]
    m = []
    for anno in [ora.year] + ([ora.year - 1] if ora.month <= 3 else []):
        try:
            m += PO.moduli(anno)
        except requests.HTTPError:
            print(f"moduli dei deputati {anno}: elenco non disponibile")
    m = [x for x in m if x["pub"] >= ora.tz_localize(None) - pd.Timedelta(days=90)]
    letti = set(v["letti"])
    for x in [x for x in m if x["id"] not in letti][:200]:
        try:
            o = PO.operazioni(x, LU.SOGLIE)
        except Exception as e:
            print(f"modulo {x['id']}: {type(e).__name__}")
            continue
        letti.add(x["id"])
        v["deputati"] += [[str(x["pub"].date()), f"{x['chi']} ({x['stato']})", nome(y["t"]), y["op"], y["opzione"], PO.somma(y), str(y["data"].date()), PO.pdf(x)] for y in o or []]
    v["letti"] = sorted(letti & {x["id"] for x in m}) if m else v["letti"]
    v["deputati"] = sorted(v["deputati"], key=lambda x: (x[0], x[6]), reverse=True)[:200]
    out["politica"] = v


def main(archivio, storico):
    ora, storico = pd.Timestamp.now("UTC"), pathlib.Path(storico)
    az, n1 = azioni(storico / "azioni", ora)
    cr, n2 = crypto(storico / "crypto", ora)
    print(f"Barre nuove: azioni {n1}, crypto {n2}")
    out, fino = fai_titoli(archivio, ora)
    g = {t: az[t, "1d"] for t in AZ}
    out["veloci"] = fai_veloci({**cr, **{t: az[t, "1h"] for t in AZ}}, az["SPY", "1h"].Close)
    out["sedute"] = fai_sedute(g, az["^GSPC", "1d"].Close)
    out["risalite"] = fai_risalite(g, ora)
    out["tempi"] = fai_tempi(*(tg := tutti_i_giorni(g, archivio, ora)), ora)
    out["scatti"] = fai_scatti(*tg, fai_vix(storico / "azioni", ora), ora)
    dati27, altre = I.leggi(archivio)[0], importanti(storico / "importanti", ora)
    ore = {**{t: d for (t, p), d in dati27.items() if p == "1h"}, **{t: d for (t, p), d in az.items() if p == "1h"}, **{t: altre[t, "1h"] for t in LA.NUOVE if (t, "1h") in altre}}
    out["lampo"] = fai_lampo({**tg[0], **{t: altre[t, "1d"] for t in LA.NUOVE if (t, "1d") in altre}}, {t: d for t, d in ore.items() if LA.GRUPPI.get(t, "crypto") != "crypto"}, cr, ora, {"1d": az["^GSPC", "1d"].Close, "1h": az["SPY", "1h"].Close})
    try:        # non si usano ancora: si conservano perche' Yahoo li cancella dopo 60 giorni
        print("Azioni a 15 minuti conservate:", len(quarti(storico / "minuti", sorted({t for t, x in LA.GRUPPI.items() if x != "crypto"} | set(AZ)), ora)))
    except Exception as x:
        print(f"15 minuti non conservati: {type(x).__name__}: {x}")
    out["lunghi"] = LU.riassunto({**{t: T.pulisci(t, d) for t, d in tg[0].items()}, **{t: altre[t, "1d"] for t in LA.NUOVE if (t, "1d") in altre}}, lambda t: LA.NUOVE.get(t) or NOMI.get(t, t), az["^GSPC", "1d"].Close)
    if len(out["lunghi"]["titoli"]) != len(LU.SOGLIE):
        raise ValueError(f"crolli lunghi: {len(out['lunghi']['titoli'])} titoli su {len(LU.SOGLIE)}")
    lun = {**{t: T.pulisci(t, d) for t, d in tg[0].items()}, **{t: altre[t, "1d"] for t in LA.NUOVE if (t, "1d") in altre}}
    nome = lambda t: LA.NUOVE.get(t) or NOMI.get(t, t)
    out["bolle"] = dict(numeri=BO.DATI, cali=BO.CALI, titoli={t: dict(nome=nome(t), g=BO.gruppo(t), **BO.adesso(t, lun[t].Close.dropna())) for t in LU.SOGLIE if t in lun})
    fatte = storico / "traduzioni.json"
    tr = json.loads(fatte.read_text()) if fatte.exists() else {}

    def ita(x):
        if x not in tr and (y := spiega.traduci(x)):
            tr[x] = y
        return tr.get(x, "")
    try:
        politica(out, storico / "dashboard" / "politica.json", ita, nome, ora)
    except Exception as x:
        print(f"politica non aggiornata: {type(x).__name__}: {x}")
    try:        # se le fonti non rispondono restano le notizie di ieri
        n, bene = NO.raccogli(24 * 7)
        if n:       # si aggiungono a quelle gia' salvate: se oggi Google non risponde non si perde niente
            visti, u = [], []
            for q in pd.date_range(ora - pd.Timedelta(days=7), ora, freq="30min"):      # le stesse scelte fatte dal vivo
                u += NO.scegli([x for x in n if x["quando"] <= q], visti, q)
            fn = storico / "dashboard" / "notizie.json"
            vecchie = [(x + ["", ""])[:10] for x in json.loads(fn.read_text()) if x[1] > (ora - pd.Timedelta(days=14)).timestamp() // 60] if fn.exists() else []
            nuove = [[LA.NUOVE.get(x["t"]) or NOMI.get(x["t"], x["t"]), int(x["quando"].timestamp() // 60), x["tipo"], x["segno"], x["voce"], x["titolo"], x["fonte"], x["link"], "" if x["fonte"] == "SEC" else ita(x["titolo"]), spiega.significato(x)] for x in u]
            gia, codice = {x[7] for x in nuove}, {nome(t): t for t in NO.CERCA}
            for x in vecchie:
                if x[7] not in gia and not any(y[6] != "SEC" != x[6] and NO.uguali(x[5], y[5]) for y in nuove):
                    nuove.append(x[:8] + [x[8] or ("" if x[6] == "SEC" else ita(x[5])), x[9] or spiega.significato(dict(t=codice.get(x[0], x[0]), tipo=x[2], fonte=x[6], voci=[k for k, y in NO.SEC.items() if y in x[5]]))])
            out["notizie"] = sorted(nuove, key=lambda x: -x[1])
    except Exception as x:
        print(f"notizie non aggiornate: {type(x).__name__}: {x}")
    fatte.write_text(json.dumps(dict(list(tr.items())[-600:]), ensure_ascii=False))
    out["aggiornato"] = dict(quando=ora.strftime("%Y-%m-%dT%H:%MZ"), borsa=str(az["^GSPC", "1d"].index[-1].date()), crypto=max(d.index[-1] for d in cr.values()).strftime("%Y-%m-%dT%H:%MZ"))
    if ora - fino > pd.Timedelta(days=2):
        raise ValueError(f"l'archivio dei 27 titoli e' fermo al {fino}")
    cart = storico / "dashboard"
    cart.mkdir(exist_ok=True)
    controlla_json(out, cart)
    (cart / "lenti.json").unlink(missing_ok=True)      # sostituito da sedute.json
    for k, d in out.items():
        (cart / f"{k}.json").write_text(json.dumps(d, ensure_ascii=False, separators=(",", ":"), allow_nan=False))
    f = storico / "diario.csv"
    if not f.exists():
        f.write_text("quando,ultima_seduta,barre_azioni,barre_crypto,casi_cali,casi_veloci,casi_sedute,casi_notte\n")
    with f.open("a") as h:
        h.write(",".join(map(str, (out["aggiornato"]["quando"], out["aggiornato"]["borsa"], n1, n2, sum(r["n"] for r in out["riassunto"]["regole"]), len(out["veloci"]["casi"]), len(out["sedute"]["casi"]), len(out["risalite"]["casi"])))) + "\n")
    print(f.read_text())


if __name__ == "__main__":
    main(*sys.argv[1:3])
