"""
Raccolta prezzi + avvisi (gira ogni 15 minuti su GitHub Actions).

Ad ogni giro:
  1. scarica le ultime barre a 15 minuti, pre-market e after-hours inclusi;
  2. tiene solo i titoli con dati "freschi" (a mercato chiuso non cambia nulla);
  3. salva i prezzi su Supabase e manda gli avvisi di calo / rialzo;
  4. controlla le regole "se e' sceso/salito di X% in N ore o N giorni, poi di solito sale/scende"
     (tabella rule_stats, aggiornata ogni giorno da learn.py) e manda UN messaggio con tutte
     quelle che scattano adesso;
  5. (solo se ENABLE_CURVE_SIGNALS) il vecchio segnale a polinomio;
  6. verifica come sono andati i segnali inviati in precedenza.
"""

import time
import traceback
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import numpy as np
import yfinance as yf

import config
import model
import rules
from common import get_supabase, send_telegram, send_telegram_long

supabase = None   # creato in main()
STOCKS = config.STOCKS


def fetch_bars():
    """Ultimi 5 giorni a 15 minuti, con pre/after-market. Ritorna {ticker: Series dei prezzi}."""
    bars = {}
    for i in range(0, len(STOCKS), config.CHUNK_SIZE):
        chunk = STOCKS[i:i + config.CHUNK_SIZE]
        try:
            df = yf.download(
                chunk, period="5d", interval="15m", group_by="ticker",
                threads=True, progress=False, auto_adjust=True, prepost=True,
            )
        except Exception as e:
            print(f"Errore download blocco {i // config.CHUNK_SIZE + 1}: {e}")
            continue
        for t in chunk:
            try:
                s = df[t]["Close"].dropna().astype(float)
            except (KeyError, TypeError):
                print(f"Nessun dato per {t}.")
                continue
            if len(s):
                bars[t] = s
        time.sleep(2)
    return bars


def fresh_prices(bars):
    """Solo i titoli con una barra recente: a mercato chiuso il prezzo e' fermo e non serve."""
    now = datetime.now(timezone.utc)
    prices = {}
    for t, s in bars.items():
        ts = s.index[-1]
        ts = ts.tz_convert("UTC") if ts.tzinfo else ts.tz_localize("UTC")
        age_min = (now - ts.to_pydatetime()).total_seconds() / 60
        if age_min <= config.STALE_MINUTES:
            prices[t] = float(s.iloc[-1])
    print(f"Prezzi aggiornati per {len(prices)} titoli su {len(STOCKS)} "
          f"(gli altri hanno il mercato chiuso o nessun dato).")
    return prices


def store_prices(prices):
    if not prices:
        return
    now = datetime.now(tz=timezone.utc).isoformat()
    rows = [{"ticker": t, "price": p, "timestamp": now} for t, p in prices.items()]
    supabase.table("stock_prices").insert(rows).execute()


def fetch_recent_records(since_iso):
    rows, start, page = [], 0, 1000
    while True:
        res = (
            supabase.table("stock_prices")
            .select("ticker,price,timestamp")
            .gte("timestamp", since_iso)
            .order("timestamp")
            .range(start, start + page - 1)
            .execute()
        )
        rows.extend(res.data)
        if len(res.data) < page:
            break
        start += page
    return rows


# Cosa e' successo dopo mosse simili (almeno 6% in giu' o 7% in su in 3 ore), prezzi a 1 ora di Yahoo e Binance:
# quota di volte in cui il prezzo era piu' in alto dopo 1 ora, 1 giorno, 1 settimana.
ESITI = {
    ("crypto", "giu"): "In passato (1361 casi su 5 crypto) era piu' in alto dopo 1 ora il 64% delle volte, dopo 1 giorno il 63%, dopo 1 settimana il 61%. Di solito circa 51%.",
    ("crypto", "su"): "In passato (1060 casi su 5 crypto) era piu' in alto dopo 1 ora il 47% delle volte, dopo 1 giorno il 55%, dopo 1 settimana il 58%. Di solito circa 51%.",
    ("azioni", "giu"): "In passato (86 casi su 16 azioni USA) era piu' in alto dopo 1 giorno il 52% delle volte, dopo 1 settimana il 56%: quasi come al solito.",
    ("azioni", "su"): "In passato (solo 49 casi su 16 azioni USA) era piu' in alto dopo 1 giorno il 37% delle volte: spesso ha restituito parte del rialzo.",
}


def gia_avvisato(old, campo, valore, soglia):
    """Vero se questa mossa e' gia' stata segnalata da poco e non e' cresciuta abbastanza."""
    if old is None or not old.get(campo) or old[campo] < soglia:
        return False
    quando = datetime.fromisoformat(old["calculated_at"].replace("Z", "+00:00"))
    if quando.tzinfo is None:
        quando = quando.replace(tzinfo=timezone.utc)
    recente = datetime.now(timezone.utc) - quando < timedelta(hours=config.RIPETI_ORE)
    return recente and valore < old[campo] * config.RIPETI_SE


def messaggio_mossa(ticker, verso, pct, da, a, quando_da, quando_a):
    it = [datetime.fromisoformat(x.replace("Z", "+00:00")).astimezone(ZoneInfo("Europe/Rome")) for x in (quando_da, quando_a)]
    luna = "\U0001F319 " if it[1].hour >= 22 or it[1].hour < 8 else ""
    testa = f"\U0001F53B CALO - {ticker}" if verso == "giu" else f"\U0001F7E2 RIALZO - {ticker}"
    futuro = ticker.endswith("=F") or ticker in ("GLD", "SLV", "USO", "UNG", "DBC")
    esito = "" if futuro else "\n\n" + ESITI["crypto" if ticker.endswith("-USD") else "azioni", verso]
    return (f"{luna}{testa}\n{'-' if verso == 'giu' else '+'}{pct:.1f}% nelle ultime {config.LOOKBACK_HOURS} ore: da {da:g} a {a:g}\n"
            f"Dalle {it[0]:%H:%M} alle {it[1]:%H:%M} del {it[1]:%d/%m} (ora italiana){esito}")


def check_dropdowns(current_prices, by_ticker):
    """Cali dal massimo della finestra."""
    existing = {}
    res = supabase.table("dropdowns").select("*").order("calculated_at", desc=True).execute()
    for row in res.data:
        existing.setdefault(row["ticker"], row)

    now = datetime.now(timezone.utc).isoformat()

    for ticker, recs in by_ticker.items():
        final_price = current_prices.get(ticker)
        if final_price is None:
            continue

        prices = [r["price"] for r in recs]
        timestamps = [r["timestamp"] for r in recs]
        max_price, min_price, initial_price = max(prices), min(prices), prices[0]
        dropdown = (max_price - final_price) / max_price * 100

        payload = {
            "ticker": ticker,
            "initial_price": initial_price,
            "final_price": final_price,
            "max_price": max_price,
            "min_price": min_price,
            "dropdown": dropdown,
            "start_timestamp": timestamps[0],
            "end_timestamp": timestamps[-1],
            "calculated_at": now,
        }

        old = existing.get(ticker)
        soglia = config.ALERT_PER_TITOLO.get(ticker, config.ALERT_THRESHOLD)
        if gia_avvisato(old, "dropdown", dropdown, soglia):
            continue
        if old is None:
            supabase.table("dropdowns").insert(payload).execute()
            print(f"{ticker}: nuovo record dropdown {dropdown:.2f}%")
            updated = True
        elif dropdown > old["dropdown"] or dropdown >= soglia:
            supabase.table("dropdowns").update(payload).eq("id", old["id"]).execute()
            print(f"{ticker}: record dropdown aggiornato a {dropdown:.2f}%")
            updated = True
        else:
            updated = False

        if updated and dropdown >= soglia:
            quando = timestamps[len(prices) - 1 - prices[::-1].index(max_price)]      # l'ultima volta che ha toccato l'estremo
            send_telegram(messaggio_mossa(ticker, "giu", dropdown, max_price, final_price, quando, timestamps[-1]), sempre=True)


def check_rises(current_prices, by_ticker):
    """Rialzi dal minimo della finestra."""
    existing = {}
    res = supabase.table("risings").select("*").order("calculated_at", desc=True).execute()
    for row in res.data:
        existing.setdefault(row["ticker"], row)

    now = datetime.now(timezone.utc).isoformat()

    for ticker, recs in by_ticker.items():
        final_price = current_prices.get(ticker)
        if final_price is None:
            continue

        prices = [r["price"] for r in recs]
        timestamps = [r["timestamp"] for r in recs]
        max_price, min_price, initial_price = max(prices), min(prices), prices[0]
        rise = (final_price - min_price) / min_price * 100

        payload = {
            "ticker": ticker,
            "initial_price": initial_price,
            "final_price": final_price,
            "max_price": max_price,
            "min_price": min_price,
            "rise": rise,
            "start_timestamp": timestamps[0],
            "end_timestamp": timestamps[-1],
            "calculated_at": now,
        }

        old = existing.get(ticker)
        soglia = config.RISE_PER_TITOLO.get(ticker, config.RISE_THRESHOLD)
        if gia_avvisato(old, "rise", rise, soglia):
            continue
        if old is None:
            supabase.table("risings").insert(payload).execute()
            print(f"{ticker}: nuovo record rise {rise:.2f}%")
            updated = True
        elif rise > old["rise"] or rise >= soglia:
            supabase.table("risings").update(payload).eq("id", old["id"]).execute()
            print(f"{ticker}: record rise aggiornato a {rise:.2f}%")
            updated = True
        else:
            updated = False

        if updated and rise >= soglia:
            quando = timestamps[len(prices) - 1 - prices[::-1].index(min_price)]      # l'ultima volta che ha toccato l'estremo
            send_telegram(messaggio_mossa(ticker, "su", rise, min_price, final_price, quando, timestamps[-1]), sempre=True)


def hours(bars):
    return f"{bars * 15 / 60:g}h"


def signal_message(ticker, W, F, bucket, r, price):
    d = r["direction"]
    p_all = r["p_up_all"] if d == 1 else 1 - r["p_up_all"]
    p_oos = r["p_up_oos"] if d == 1 else 1 - r["p_up_oos"]
    icon = "\U0001F4C8" if d == 1 else "\U0001F4C9"
    verb = "salito" if d == 1 else "sceso"
    return (
        f"{icon} SEGNALE STATISTICO - {ticker}\n"
        f"Prezzo: {price:.4g}\n"
        f"Situazione ({hours(W)}): {model.bucket_label(bucket)}\n"
        f"In passato, su {ticker}, in situazioni simili il prezzo e' {verb} "
        f"nelle {hours(F)} successive nel {p_all * 100:.0f}% dei casi "
        f"(n={r['n_all']}; su dati mai visti: {p_oos * 100:.0f}%, n={r['n_oos']}).\n"
        f"Non e' una previsione certa: e' una tendenza statistica."
    )


def check_signals(bars, prices):
    stats = supabase.table("signal_stats").select("*").eq("validated", True).execute().data
    if not stats:
        print("Nessun segnale statistico validato al momento (e' normale: succede spesso).")
        return
    by_ticker = {}
    for r in stats:
        by_ticker.setdefault(r["ticker"], []).append(r)

    since = (datetime.now(timezone.utc) - timedelta(hours=config.SIGNAL_COOLDOWN_HOURS)).isoformat()
    recent = (supabase.table("signals_log").select("ticker,window_bars,fwd_bars,bucket")
              .eq("kind", "curve").gte("created_at", since).execute().data)
    recent_keys = {(r["ticker"], r["window_bars"], r["fwd_bars"], r["bucket"]) for r in recent}

    sent = 0
    for t, rules in by_ticker.items():
        if t not in prices:                # solo titoli con dati freschi
            continue
        s = bars[t]
        close = s.to_numpy(float)
        _, dates, _ = rules.to_arrays(s)
        current = {}                       # caso attuale per ogni finestra
        for r in rules:
            W, F, bucket = r["window_bars"], r["fwd_bars"], r["bucket"]
            if W not in current:
                current[W] = model.current_bucket(close, dates, W)
            key = (t, W, F, bucket)
            if current[W] != bucket or key in recent_keys:
                continue
            send_telegram(signal_message(t, W, F, bucket, r, prices[t]))
            supabase.table("signals_log").insert({
                "ticker": t, "window_bars": W, "fwd_bars": F, "bucket": bucket,
                "direction": r["direction"], "price0": prices[t], "p_up": r["p_up_all"],
                "kind": "curve", "horizon_minutes": 15 * F,
            }).execute()
            recent_keys.add(key)
            sent += 1
    print(f"Segnali statistici inviati: {sent}")


def check_rules(bars, prices):
    """Regole "calo/rialzo in un intervallo -> esito": un solo messaggio con tutto quello che scatta ora."""
    q = (supabase.table("rule_stats").select("*")
         .gte("prob_dir", config.MIN_NOTIFY_PROB).gte("n_all", config.MIN_NOTIFY_N))
    if config.NOTIFY_ONLY_VALIDATED:
        q = q.eq("validated", True)
    stats = q.execute().data
    if not stats:
        print("Nessuna regola con probabilita' sufficiente al momento (normale con pochi dati).")
        return

    daily = {}
    if any(r["timeframe"] == "d" for r in stats):
        daily = rules.download(sorted({r["ticker"] for r in stats if r["timeframe"] == "d"}), "1mo", "1d", False)

    now = datetime.now(timezone.utc)
    since = (now - timedelta(days=21)).isoformat()
    log = (supabase.table("signals_log").select("ticker,rule_key,created_at")
           .eq("kind", "rule").gte("created_at", since).execute().data)
    last_sent = {}
    for r in log:
        t = datetime.fromisoformat(r["created_at"].replace("Z", "+00:00"))
        k = (r["ticker"], r["rule_key"])
        last_sent[k] = max(last_sent.get(k, t), t)

    arrays = {}
    hits = {}
    for r in stats:
        t, tf = r["ticker"], r["timeframe"]
        if (t, tf) not in arrays:
            arr = None
            if tf == "h" and t in prices and t in bars:
                c, d, _ = rules.to_arrays(bars[t])
                arr = (c, d, prices[t])
            elif tf == "d" and t in daily:
                s = daily[t]
                age = (now.date() - s.index[-1].date()).days
                if age <= 5:
                    c, d, _ = rules.to_arrays(s)
                    arr = (c, d, float(c[-1]))
            arrays[(t, tf)] = arr
        arr = arrays[(t, tf)]
        if arr is None:
            continue
        chg = rules.triggered(r, arr[0], arr[1])
        if chg is None:
            continue
        key = rules.rule_key(r)
        hm = rules.horizon_minutes(tf, r["horizon_len"])
        cooldown = timedelta(minutes=max(hm, 60 * config.SIGNAL_COOLDOWN_HOURS))
        if (t, key) in last_sent and now - last_sent[(t, key)] < cooldown:
            continue
        hits.setdefault(t, []).append((r, chg, arr[2], key, hm))

    if not hits:
        print("Nessuna regola scatta in questo momento.")
        return

    blocks = []
    log_rows = []
    for t, lst in sorted(hits.items()):
        best = {}
        for h in lst:            # tra soglie diverse della stessa regola tiene la piu' probabile
            r = h[0]
            g = (r["timeframe"], r["window_len"], r["horizon_len"], r["kind"])
            if g not in best or float(r["prob_dir"]) > float(best[g][0]["prob_dir"]):
                best[g] = h
        chosen = sorted(best.values(), key=lambda h: -float(h[0]["prob_dir"]))[:config.MAX_RULES_PER_TICKER]
        price = lst[0][2]
        ups = sum(1 for h in chosen if h[0]["direction"] == 1)
        icon = "\U0001F4C8" if ups * 2 >= len(chosen) else "\U0001F4C9"
        lines = [f"{icon} {t} - prezzo {price:.4g}"]
        lines += [rules.describe(h[0], h[1], h[2]) for h in chosen]
        blocks.append("\n".join(lines))
        for r, chg, p0, key, hm in lst:          # registra tutte quelle scattate (anche non mostrate)
            log_rows.append({
                "ticker": t, "kind": "rule", "rule_key": key, "horizon_minutes": hm,
                "direction": r["direction"], "price0": p0, "p_up": r["p_up_all"],
            })

    header = (f"\U0001F514 REGOLE STATISTICHE - {len(blocks)} titoli\n"
              f"(probabilita' storica, non certezza)")
    send_telegram_long(header + "\n\n" + "\n\n".join(blocks))
    supabase.table("signals_log").insert(log_rows).execute()
    print(f"Regole scattate: {len(log_rows)} su {len(blocks)} titoli.")


def resolve_signals(prices):
    """Dopo l'orizzonte previsto, registra cosa e' davvero successo (verifica dal vivo)."""
    rows = supabase.table("signals_log").select("*").eq("resolved", False).execute().data
    now = datetime.now(timezone.utc)
    for r in rows:
        created = datetime.fromisoformat(r["created_at"].replace("Z", "+00:00"))
        horizon = timedelta(minutes=r.get("horizon_minutes") or 15 * (r.get("fwd_bars") or 0))
        if now < created + horizon:
            continue
        upd = {"resolved": True, "resolved_at": now.isoformat()}
        price = prices.get(r["ticker"])
        if price is not None and now <= created + 2 * horizon:    # troppo in ritardo = non confrontabile
            upd["outcome_pct"] = (price - r["price0"]) / r["price0"] * 100
        supabase.table("signals_log").update(upd).eq("id", r["id"]).execute()


def clean_old_records():
    cutoff = datetime.now(tz=timezone.utc) - timedelta(days=config.RETENTION_DAYS)
    supabase.table("stock_prices").delete().lt("timestamp", cutoff.isoformat()).execute()


def safe(label, fn, *args):
    """Parti opzionali: se falliscono (es. tabella non ancora creata) il resto continua."""
    try:
        fn(*args)
    except Exception:
        print(f"[{label}] errore, proseguo con il resto:")
        traceback.print_exc()


def main():
    global supabase
    supabase = get_supabase()

    clean_old_records()
    bars = fetch_bars()
    prices = fresh_prices(bars)
    store_prices(prices)

    since = (datetime.now(tz=timezone.utc) - timedelta(hours=config.LOOKBACK_HOURS)).isoformat()
    by_ticker = {}
    for r in fetch_recent_records(since):
        by_ticker.setdefault(r["ticker"], []).append(r)

    check_dropdowns(prices, by_ticker)
    check_rises(prices, by_ticker)
    if config.ENABLE_RULES:
        safe("regole", check_rules, bars, prices)
    if config.ENABLE_CURVE_SIGNALS:
        safe("segnali curva", check_signals, bars, prices)
    safe("verifica segnali", resolve_signals, prices)


if __name__ == "__main__":
    main()
