"""Motore condiviso da backtest e avvisi dal vivo: stesse regole, stesso codice.

Un CALO scatta quando la chiusura scende di almeno X% sotto la chiusura piu' alta delle ultime W barre
(e la barra prima non era ancora sotto soglia). Dopo lo scatto si guarda, entro H barre, se la chiusura:
  - recupera META' del calo   (r50)
  - torna al prezzo di prima  (r100)
Tutto cio' che serve a decidere e' noto alla chiusura della barra dello scatto: niente sguardi al futuro.
"""
import numpy as np
import pandas as pd

# (codice, etichetta, barre finestra W, barre orizzonte H, etichetta orizzonte, soglie %)
REGOLE_AZIONI = {
    "1h": [("1ora", "1 ora", 1, 7, "1 giorno di borsa", (1, 2, 3, 5)),
           ("5ore", "5 ore", 5, 35, "5 giorni di borsa", (2, 3, 5, 10))],
    "1d": [("1g", "1 giorno", 1, 21, "1 mese", (3, 5, 7, 10)),
           ("5g", "1 settimana", 5, 21, "1 mese", (5, 10, 15)),
           ("1m", "1 mese", 21, 63, "3 mesi", (10, 15, 20, 30)),
           ("3m", "3 mesi", 63, 126, "6 mesi", (20, 30, 40))],
}
REGOLE_CRYPTO = {
    "1h": [("1ora", "1 ora", 1, 24, "1 giorno", (2, 3, 5, 10)),
           ("5ore", "5 ore", 5, 120, "5 giorni", (3, 5, 10, 15))],
    "1d": [("1g", "1 giorno", 1, 30, "1 mese", (5, 10, 15)),
           ("5g", "1 settimana", 7, 30, "1 mese", (10, 20, 30)),
           ("1m", "1 mese", 30, 90, "3 mesi", (10, 20, 30, 40)),
           ("3m", "3 mesi", 90, 180, "6 mesi", (30, 50))],
}


def scatti(C, W, X):
    """Indici delle barre in cui il calo supera X% per la prima volta, e indice del massimo di partenza."""
    n = len(C)
    if n <= W + 1:
        return np.array([], int), np.array([], int)
    v = np.lib.stride_tricks.sliding_window_view(C, W + 1)
    # in caso di massimi uguali prende l'ultimo: l'inizio piu' vicino alla discesa
    pk = np.arange(n - W) + W - np.argmax(v[:, ::-1], axis=1)
    calo = np.full(n, 0.0)
    calo[W:] = C[W:] / C[pk] - 1
    picco = np.arange(n)
    picco[W:] = pk
    sotto = calo <= -X / 100 + 1e-12
    primo = sotto & ~np.r_[False, sotto[:-1]]
    i = np.flatnonzero(primo)
    return i, picco[i]


def giorno(ts):
    """Data di borsa (senza fuso) di un istante."""
    return pd.Timestamp(ts).tz_localize(None).normalize()


class Contesto:
    """Dati giornalieri del titolo e del riferimento, per capire se il calo sembra panico."""

    def __init__(self, g, rif=None, utili=None):
        self.C = g.Close
        self.sma = g.Close.rolling(200).mean()
        self.vm = g.Volume.rolling(50).mean().shift(1)
        self.V = g.Volume
        self.utili = None if utili is None else np.array(sorted({giorno(u) for u in utili}), "datetime64[ns]")
        self.rif = rif      # serie delle chiusure del riferimento, stesso passo temporale

    def valuta(self, t0, t1, calo, intraday):
        """t0 = massimo di partenza, t1 = scatto, calo in % negativo. True/False/None (non si sa)."""
        d0, d1 = giorno(t0), giorno(t1)
        # tendenza: prima del calo il titolo era sopra la media a 200 giorni (solo giorni gia' chiusi)
        lim = d0 - pd.Timedelta(days=1) if intraday else d0
        c, s = self.C.loc[:lim], self.sma.loc[:lim]
        trend = None if not len(s) or np.isnan(s.iloc[-1]) else bool(c.iloc[-1] > s.iloc[-1])
        # mercato: nello stesso intervallo il riferimento ha perso almeno il 30% di quanto ha perso il titolo
        mercato = None
        if self.rif is not None:
            a, b = self.rif.loc[:t0], self.rif.loc[:t1]
            if len(a) and len(b):
                mercato = bool((b.iloc[-1] / a.iloc[-1] - 1) * 100 <= 0.3 * calo)
        # trimestrale: pubblicata durante il calo o il giorno prima = c'e' una notizia vera
        senza_utili = None
        if self.utili is not None and len(self.utili) and d0 >= pd.Timestamp(self.utili[0]):
            u = self.utili
            senza_utili = not bool(((u >= np.datetime64(d0 - pd.Timedelta(days=1))) & (u <= np.datetime64(d1))).any())
        volume = None
        if not intraday:
            r = (self.V / self.vm).loc[d0:d1].iloc[1:]
            if len(r) and r.notna().any():
                volume = bool(r.max() >= 1.5)
        return dict(trend=trend, mercato=mercato, senza_utili=senza_utili, volume=volume)


def panico(f, crypto):
    """Calo 'da panico' (non giustificato da una notizia propria del titolo).

    Azioni: scende anche il mercato E nessuna trimestrale di mezzo. E' la combinazione risultata migliore
    sul primo 70% dello storico e confermata sull'ultimo 30%; la tendenza a 200 giorni invece non aiutava.
    Crypto: nessun filtro migliorava i risultati, quindi conta solo la velocita' del crollo.
    """
    return True if crypto else f["mercato"] is True and f["senza_utili"] is not False


def eventi(df, W, X, H, tz=None):
    """Tutti gli episodi non sovrapposti. Ogni riga ha inizio, scatto, minimo, meta' recupero, recupero."""
    C, L, O = df.Close.to_numpy(float), df.Low.to_numpy(float), df.Open.to_numpy(float)
    T, n = df.index, len(df)
    ii, pp = scatti(C, W, X)
    out, libero = [], -1
    for i, p in zip(ii, pp):
        if i <= libero:
            continue
        fine = min(i + H, n - 1)
        dopo = C[i + 1:fine + 1]
        meta, pieno = C[i] + (C[p] - C[i]) / 2, C[p]
        a = np.flatnonzero(dopo >= meta)
        b = np.flatnonzero(dopo >= pieno)
        j50 = i + 1 + a[0] if len(a) else None
        j100 = i + 1 + b[0] if len(b) else None
        completo = i + H < n
        # minimo toccato (in chiusura) prima del recupero, o entro l'orizzonte
        stop = j100 if j100 is not None else fine
        jm = i + int(np.argmin(C[i:stop + 1]))
        ing = O[i + 1] if i + 1 < n and O[i + 1] > 0 else C[i]
        s50 = j50 if j50 is not None else fine
        out.append(dict(
            i=int(i), inizio=T[p], scatto=T[i], minimo=T[jm],
            t50=T[j50] if j50 is not None else None, t100=T[j100] if j100 is not None else None,
            p_inizio=C[p], p_scatto=C[i], p_min=C[jm], calo=(C[i] / C[p] - 1) * 100, calo_max=(C[jm] / C[p] - 1) * 100,
            g50=(meta / C[i] - 1), r50=j50 is not None, r100=j100 is not None,
            b50=None if j50 is None else int(j50 - i), b100=None if j100 is None else int(j100 - i),
            rit=(C[i + H] / ing - 1) * 100 if completo else None,
            peggio=(L[i + 1:s50 + 1].min() / ing - 1) * 100 if fine > i else 0.0,
            completo=completo))
        libero = j100 if j100 is not None else i + H
    return out


def base(C, H):
    """Per ogni barra: massimo rialzo (in chiusura) nelle H barre dopo, e rendimento a H."""
    n = len(C)
    v = np.lib.stride_tricks.sliding_window_view(C[1:], H).max(axis=1)     # lunghezza n-H
    return v / C[:n - H] - 1, C[H:] / C[:n - H] - 1
