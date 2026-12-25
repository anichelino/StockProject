"""Titoli seguiti: uno per categoria. (ticker Yahoo, nome, categoria)"""
AZIONI = [
    ("AAPL", "Apple", "Elettronica"),
    ("MSFT", "Microsoft", "Software"),
    ("GOOGL", "Alphabet (Google)", "Internet"),
    ("AMZN", "Amazon", "E-commerce"),
    ("NVDA", "Nvidia", "Chip"),
    ("ASML", "ASML", "Macchine per chip"),   # quotata al Nasdaq ma non nell'S&P 500 (olandese)
    ("KO", "Coca-Cola", "Bevande"),
    ("PM", "Philip Morris", "Tabacco"),
    ("PG", "Procter & Gamble", "Beni di consumo"),
    ("WMT", "Walmart", "Supermercati"),
    ("MCD", "McDonald's", "Ristorazione"),
    ("JNJ", "Johnson & Johnson", "Farmaceutica"),
    ("JPM", "JPMorgan", "Banche"),
    ("V", "Visa", "Pagamenti"),
    ("XOM", "Exxon Mobil", "Petrolio"),
    ("CAT", "Caterpillar", "Industria"),
]
CRYPTO = [
    ("BTC-USD", "Bitcoin", "Crypto"),
    ("ETH-USD", "Ethereum", "Crypto"),
    ("BNB-USD", "BNB", "Crypto"),
    ("XRP-USD", "XRP", "Crypto"),
    ("SOL-USD", "Solana", "Crypto"),
]
# Fondi quotati a New York che seguono il prezzo della materia prima. Non i future: quando il future "scade"
# e passa al mese dopo, Yahoo mostra salti finti (gas -47% in un giorno a gennaio 2026).
MATERIE = [
    ("GLD", "Oro", "Materie prime"),
    ("SLV", "Argento", "Materie prime"),
    ("CPER", "Rame", "Materie prime"),
    ("USO", "Petrolio", "Materie prime"),
    ("UNG", "Gas naturale", "Materie prime"),
    ("WEAT", "Grano", "Materie prime"),
]
TUTTI = AZIONI + CRYPTO + MATERIE
NOME = {t: n for t, n, _ in TUTTI}
CATEGORIA = {t: c for t, _, c in TUTTI}
E_CRYPTO = {t for t, _, _ in CRYPTO}
CLASSE = {t: c for c, g in (("azioni", AZIONI), ("crypto", CRYPTO), ("materie", MATERIE)) for t, _, _ in g}
MERCATO = "SPY"      # riferimento per le azioni; per le crypto minori si usa Bitcoin


def riferimento(t):
    if t in E_CRYPTO:
        return None if t == "BTC-USD" else "BTC-USD"
    return MERCATO if CLASSE[t] == "azioni" else None
