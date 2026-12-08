"""
Escáner personal de volumen en Binance (spot) + sentimiento de mercado (Futuros).
NO ejecuta órdenes. Solo te avisa para que decidas tú manualmente.

Incluye:
- Alertas de volumen (spot USDT)
- Fear & Greed Index (independent + contexto en volumen)
- Long/Short Ratio (top N futuros por volumen)
- Funding Rate extremo (TODOS los perpetuos USDT-M de Binance)
"""
import asyncio
import collections
import json
import logging
import os
import time

import httpx
import websockets

# ─── Configuración base ───────────────────────────────────────────────────────
TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"]
CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]
QUOTE = os.environ.get("QUOTE_ASSET", "USDT")
INTERVAL = os.environ.get("INTERVAL", "1m")
WINDOW = int(os.environ.get("WINDOW", "20"))
VOL_RATIO = float(os.environ.get("VOL_RATIO", "3"))
MIN_MOVE = float(os.environ.get("MIN_MOVE", "0.02"))
MIN_QUOTE_VOL = float(os.environ.get("MIN_QUOTE_VOL", "50000"))
COOLDOWN = int(os.environ.get("COOLDOWN", "900"))
STREAMS_PER_CONN = int(os.environ.get("STREAMS_PER_CONN", "200"))
MIN_24H_QUOTE_VOL = float(os.environ.get("MIN_24H_QUOTE_VOL", "100000"))
PRELOAD_LIMIT = int(os.environ.get("PRELOAD_LIMIT", "400"))
PRELOAD_CONCURRENCY = int(os.environ.get("PRELOAD_CONCURRENCY", "20"))

# ─── Fear & Greed ─────────────────────────────────────────────────────────────
FNG_EXTREME_FEAR = int(os.environ.get("FNG_EXTREME_FEAR", "25"))
FNG_EXTREME_GREED = int(os.environ.get("FNG_EXTREME_GREED", "75"))
FNG_CHECK_INTERVAL = int(os.environ.get("FNG_CHECK_INTERVAL", "1800"))
FNG_COOLDOWN = int(os.environ.get("FNG_COOLDOWN", "21600"))

# ─── Long/Short (top N por volumen de futuros) ────────────────────────────────
LS_TOP_N = int(os.environ.get("LS_TOP_N", "50"))                 # cuántos pares monitorear
LS_PERIOD = os.environ.get("LS_PERIOD", "15m")
LS_CHECK_INTERVAL = int(os.environ.get("LS_CHECK_INTERVAL", "600"))  # 10 min
LS_LONG_THRESHOLD = float(os.environ.get("LS_LONG_THRESHOLD", "0.70"))
LS_SHORT_THRESHOLD = float(os.environ.get("LS_SHORT_THRESHOLD", "0.70"))
LS_COOLDOWN = int(os.environ.get("LS_COOLDOWN", "3600"))
LS_CONCURRENCY = int(os.environ.get("LS_CONCURRENCY", "8"))

# ─── Funding Rate (todos los perpetuos) ───────────────────────────────────────
FUNDING_CHECK_INTERVAL = int(os.environ.get("FUNDING_CHECK_INTERVAL", "900"))  # 15 min
FUNDING_THRESHOLD = float(os.environ.get("FUNDING_THRESHOLD", "0.001"))        # 0.1% = extremo
FUNDING_COOLDOWN = int(os.environ.get("FUNDING_COOLDOWN", "7200"))             # 2 h por símbolo

# ─── Endpoints ────────────────────────────────────────────────────────────────
BINANCE_REST = "https://api.binance.com/api/v3/exchangeInfo"
BINANCE_TICKER_24H = "https://api.binance.com/api/v3/ticker/24hr"
BINANCE_KLINES = "https://api.binance.com/api/v3/klines"
BINANCE_WS = "wss://stream.binance.com:9443/stream?streams="

FAPI_EXCHANGE = "https://fapi.binance.com/fapi/v1/exchangeInfo"
FAPI_TICKER_24H = "https://fapi.binance.com/fapi/v1/ticker/24hr"
FAPI_PREMIUM = "https://fapi.binance.com/fapi/v1/premiumIndex"
FAPI_LS_GLOBAL = "https://fapi.binance.com/futures/data/globalLongShortAccountRatio"
FAPI_LS_TOP = "https://fapi.binance.com/futures/data/topLongShortAccountRatio"
FNG_API = "https://api.alternative.me/fng/?limit=1"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bot")

sentiment_state = {
    "fng_value": None,
    "fng_label": None,
    "fng_updated": 0,
}


# ─── Utilidades ───────────────────────────────────────────────────────────────

async def notify(client, text):
    try:
        r = await client.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
            json={"chat_id": CHAT_ID, "text": text, "disable_web_page_preview": True},
            timeout=10,
        )
        r.raise_for_status()
    except Exception as e:
        log.error("Error enviando a Telegram: %s", e)


def fng_line():
    v, label = sentiment_state["fng_value"], sentiment_state["fng_label"]
    if v is None:
        return ""
    return f"\nFear & Greed: {v} ({label})"


# ─── Spot volume scanner ──────────────────────────────────────────────────────

async def fetch_symbols(client):
    for attempt in range(5):
        try:
            r = await client.get(BINANCE_REST, timeout=20)
            r.raise_for_status()
            candidates = [
                s["symbol"]
                for s in r.json()["symbols"]
                if s["status"] == "TRADING"
                and s["quoteAsset"] == QUOTE
                and s.get("isSpotTradingAllowed")
            ]
            break
        except Exception as e:
            log.warning("No pude leer exchangeInfo (%s), reintento %d", e, attempt + 1)
            await asyncio.sleep(10 * (attempt + 1))
    else:
        raise RuntimeError("No se pudo obtener la lista de pares de Binance")

    try:
        r = await client.get(BINANCE_TICKER_24H, timeout=20)
        r.raise_for_status()
        vol_map = {
            t["symbol"]: float(t.get("quoteVolume", 0))
            for t in r.json()
            if t.get("symbol") in candidates
        }
        filtered = [s for s in candidates if vol_map.get(s, 0) >= MIN_24H_QUOTE_VOL]
        filtered.sort(key=lambda s: vol_map.get(s, 0), reverse=True)
        log.info(
            "Pares spot %s: %d candidatos → %d tras filtro 24h (>= %.0f)",
            QUOTE, len(candidates), len(filtered), MIN_24H_QUOTE_VOL
        )
        return filtered
    except Exception as e:
        log.warning("No pude obtener ticker 24h (%s). Uso lista sin filtrar.", e)
        return candidates


async def preload_history(client, symbols, vols):
    to_load = symbols[:PRELOAD_LIMIT]
    if not to_load:
        return
    sem = asyncio.Semaphore(PRELOAD_CONCURRENCY)
    loaded = 0

    async def one(sym):
        nonlocal loaded
        async with sem:
            try:
                r = await client.get(
                    BINANCE_KLINES,
                    params={"symbol": sym, "interval": INTERVAL, "limit": WINDOW},
                    timeout=12,
                )
                r.raise_for_status()
                data = r.json()
                qvs = [float(k[5]) for k in data]
                if qvs:
                    vols[sym] = collections.deque(qvs, maxlen=WINDOW)
                    loaded += 1
            except Exception:
                pass

    await asyncio.gather(*(one(s) for s in to_load))
    log.info("Historial precargado para %d/%d pares", loaded, len(to_load))


def check(sym, k, vols, last, now):
    o, c, qv = float(k["o"]), float(k["c"]), float(k["q"])
    hist = vols.setdefault(sym, collections.deque(maxlen=WINDOW))
    result = None
    if len(hist) == WINDOW and o > 0:
        avg = sum(hist) / WINDOW
        move = (c - o) / o
        ratio = qv / avg if avg > 0 else 0.0
        if (
            ratio >= VOL_RATIO
            and move >= MIN_MOVE
            and qv >= MIN_QUOTE_VOL
            and now - last.get(sym, 0) > COOLDOWN
        ):
            last[sym] = now
            result = (ratio, move, qv)
    hist.append(qv)
    return result


async def watch_group(group, client, vols, last):
    streams = "/".join(f"{s.lower()}@kline_{INTERVAL}" for s in group)
    url = BINANCE_WS + streams
    backoff = 5
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, max_size=2**22) as ws:
                log.info("Conectado a %d pares spot", len(group))
                backoff = 5
                async for raw in ws:
                    k = json.loads(raw).get("data", {}).get("k")
                    if not k or not k.get("x"):
                        continue
                    res = check(k["s"], k, vols, last, time.time())
                    if res:
                        ratio, move, qv = res
                        base = k["s"][: -len(QUOTE)]
                        text = (
                            f"📈 {base}/{QUOTE} ({INTERVAL})\n"
                            f"Volumen: {ratio:.1f}x el promedio\n"
                            f"Subida de la vela: {move * 100:.2f}%\n"
                            f"Volumen en {QUOTE}: {qv:,.0f}"
                            f"{fng_line()}\n"
                            f"https://www.binance.com/en/trade/{base}_{QUOTE}\n\n"
                            f"Solo es una alerta. Revisa el gráfico tú mismo."
                        )
                        asyncio.create_task(notify(client, text))
        except Exception as e:
            log.warning("Conexión caída (%s). Reintento en %ds", e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 120)


# ─── Futures helpers ──────────────────────────────────────────────────────────

async def fetch_futures_symbols(client):
    """Devuelve lista de perpetuos USDT-M ordenados por volumen 24h (desc)."""
    try:
        r = await client.get(FAPI_EXCHANGE, timeout=20)
        r.raise_for_status()
        perps = [
            s["symbol"]
            for s in r.json()["symbols"]
            if s.get("contractType") == "PERPETUAL"
            and s.get("quoteAsset") == "USDT"
            and s.get("status") == "TRADING"
        ]
    except Exception as e:
        log.warning("No pude leer futures exchangeInfo: %s", e)
        return []

    try:
        r = await client.get(FAPI_TICKER_24H, timeout=20)
        r.raise_for_status()
        vol_map = {
            t["symbol"]: float(t.get("quoteVolume", 0))
            for t in r.json()
            if t.get("symbol") in perps
        }
        perps.sort(key=lambda s: vol_map.get(s, 0), reverse=True)
        log.info("Futuros USDT-M perpetuos: %d (ordenados por volumen)", len(perps))
        return perps
    except Exception as e:
        log.warning("No pude ordenar futuros por volumen: %s", e)
        return perps


# ─── Fear & Greed ─────────────────────────────────────────────────────────────

async def monitor_fear_greed(client):
    last_alert_zone = None
    last_alert_ts = 0

    while True:
        try:
            r = await client.get(FNG_API, timeout=10)
            r.raise_for_status()
            data = r.json()["data"][0]
            value = int(data["value"])
            label = data["value_classification"]

            sentiment_state["fng_value"] = value
            sentiment_state["fng_label"] = label
            sentiment_state["fng_updated"] = time.time()

            now = time.time()
            zone = None
            if value <= FNG_EXTREME_FEAR:
                zone = "fear"
            elif value >= FNG_EXTREME_GREED:
                zone = "greed"

            if zone and zone != last_alert_zone and (now - last_alert_ts) > FNG_COOLDOWN:
                emoji = "😨" if zone == "fear" else "🤑"
                msg = (
                    "Extreme Fear → posible oportunidad de compra (contrarian)"
                    if zone == "fear"
                    else "Extreme Greed → posible sobrecalentamiento"
                )
                text = (
                    f"{emoji} Fear & Greed Index: {value} — {label}\n"
                    f"{msg}\n"
                    f"Fuente: alternative.me\n"
                    f"https://alternative.me/crypto/fear-and-greed-index/"
                )
                asyncio.create_task(notify(client, text))
                last_alert_zone = zone
                last_alert_ts = now
                log.info("Alerta F&G: %d (%s)", value, label)
            elif not zone:
                last_alert_zone = None

        except Exception as e:
            log.warning("Error Fear & Greed: %s", e)

        await asyncio.sleep(FNG_CHECK_INTERVAL)


# ─── Long/Short (top N) ───────────────────────────────────────────────────────

async def monitor_long_short(client, futures_symbols):
    """Monitorea Long/Short de los top N pares por volumen."""
    symbols = futures_symbols[:LS_TOP_N]
    if not symbols:
        log.warning("No hay símbolos de futuros para Long/Short")
        return

    last_alert = {}  # symbol -> timestamp
    sem = asyncio.Semaphore(LS_CONCURRENCY)

    log.info("Long/Short activo sobre top %d futuros", len(symbols))

    while True:
        async def check_one(sym):
            async with sem:
                try:
                    r = await client.get(
                        FAPI_LS_GLOBAL,
                        params={"symbol": sym, "period": LS_PERIOD, "limit": 1},
                        timeout=10,
                    )
                    r.raise_for_status()
                    g = r.json()[0]
                    long_pct = float(g["longAccount"])
                    short_pct = float(g["shortAccount"])
                    ratio = float(g["longShortRatio"])

                    # Top traders (opcional)
                    top_long = top_short = None
                    try:
                        r2 = await client.get(
                            FAPI_LS_TOP,
                            params={"symbol": sym, "period": LS_PERIOD, "limit": 1},
                            timeout=8,
                        )
                        r2.raise_for_status()
                        t = r2.json()[0]
                        top_long = float(t["longAccount"])
                        top_short = float(t["shortAccount"])
                    except Exception:
                        pass

                    now = time.time()
                    if now - last_alert.get(sym, 0) < LS_COOLDOWN:
                        return

                    alerts = []
                    if long_pct >= LS_LONG_THRESHOLD:
                        alerts.append(f"Global Longs {long_pct*100:.1f}%")
                    if short_pct >= LS_SHORT_THRESHOLD:
                        alerts.append(f"Global Shorts {short_pct*100:.1f}%")
                    if top_long is not None and top_long >= LS_LONG_THRESHOLD:
                        alerts.append(f"Top Traders Longs {top_long*100:.1f}%")
                    if top_short is not None and top_short >= LS_SHORT_THRESHOLD:
                        alerts.append(f"Top Traders Shorts {top_short*100:.1f}%")

                    if alerts:
                        lines = [
                            f"⚖️ Long/Short {sym} ({LS_PERIOD})",
                            f"Global → L {long_pct*100:.1f}% / S {short_pct*100:.1f}% (ratio {ratio:.2f})",
                        ]
                        if top_long is not None:
                            lines.append(
                                f"Top Traders → L {top_long*100:.1f}% / S {top_short*100:.1f}%"
                            )
                        lines.append("")
                        lines.extend(f"• {a}" for a in alerts)
                        lines.append("\nDesequilibrios extremos suelen preceder correcciones.")
                        asyncio.create_task(notify(client, "\n".join(lines)))
                        last_alert[sym] = now
                        log.info("Alerta LS %s: %s", sym, alerts)

                except Exception as e:
                    log.debug("LS %s error: %s", sym, e)

        await asyncio.gather(*(check_one(s) for s in symbols))
        await asyncio.sleep(LS_CHECK_INTERVAL)


# ─── Funding Rate (TODOS los perpetuos) ───────────────────────────────────────

async def monitor_funding(client):
    """
    Usa /fapi/v1/premiumIndex sin símbolo → recibe funding de TODOS los perpetuos
    en una sola llamada. Alerta solo los extremos.
    """
    last_alert = {}  # symbol -> timestamp

    log.info("Funding Rate monitor activo (todos los perpetuos USDT-M)")

    while True:
        try:
            r = await client.get(FAPI_PREMIUM, timeout=15)
            r.raise_for_status()
            data = r.json()
            now = time.time()
            extremes = []

            for item in data:
                sym = item.get("symbol")
                rate_str = item.get("lastFundingRate")
                if not sym or rate_str is None or rate_str == "":
                    continue
                try:
                    rate = float(rate_str)
                except (TypeError, ValueError):
                    continue

                if abs(rate) < FUNDING_THRESHOLD:
                    continue
                if now - last_alert.get(sym, 0) < FUNDING_COOLDOWN:
                    continue

                extremes.append((sym, rate))
                last_alert[sym] = now

            # Ordenar por |rate| descendente y limitar spam
            extremes.sort(key=lambda x: abs(x[1]), reverse=True)
            for sym, rate in extremes[:15]:  # máx 15 alertas por ciclo
                pct = rate * 100
                direction = "POSITIVO (longs pagan)" if rate > 0 else "NEGATIVO (shorts pagan)"
                emoji = "🔥" if abs(rate) >= FUNDING_THRESHOLD * 2 else "💰"
                text = (
                    f"{emoji} Funding extremo {sym}\n"
                    f"Funding Rate: {pct:+.4f}%  ({direction})\n"
                    f"Umbral configurado: ±{FUNDING_THRESHOLD*100:.2f}%\n\n"
                    f"Funding muy alto/bajo suele indicar posicionamiento extremo."
                )
                asyncio.create_task(notify(client, text))
                log.info("Alerta Funding %s: %.4f%%", sym, pct)

        except Exception as e:
            log.warning("Error Funding Rate: %s", e)

        await asyncio.sleep(FUNDING_CHECK_INTERVAL)


# ─── Main ─────────────────────────────────────────────────────────────────────

async def main():
    limits = httpx.Limits(max_keepalive_connections=30, max_connections=50)
    async with httpx.AsyncClient(limits=limits) as client:
        # Spot
        symbols = await fetch_symbols(client)
        if not symbols:
            raise RuntimeError("No quedaron pares spot para escanear")

        # Futures
        futures_symbols = await fetch_futures_symbols(client)

        log.info(
            "Escaneando %d pares spot | %d futuros (LS top %d + Funding todos)",
            len(symbols), len(futures_symbols), min(LS_TOP_N, len(futures_symbols))
        )

        vols, last = {}, {}
        await preload_history(client, symbols, vols)

        # Background sentiment tasks
        asyncio.create_task(monitor_fear_greed(client))
        if futures_symbols:
            asyncio.create_task(monitor_long_short(client, futures_symbols))
            asyncio.create_task(monitor_funding(client))

        await notify(
            client,
            f"Bot iniciado\n"
            f"• Volumen spot: {len(symbols)} pares {QUOTE} ({INTERVAL})\n"
            f"• Fear & Greed activo\n"
            f"• Long/Short: top {min(LS_TOP_N, len(futures_symbols))} futuros\n"
            f"• Funding Rate: TODOS los perpetuos USDT-M ({len(futures_symbols)})\n"
            f"Listo para alertas.",
        )

        groups = [symbols[i:i + STREAMS_PER_CONN] for i in range(0, len(symbols), STREAMS_PER_CONN)]
        await asyncio.gather(*(watch_group(g, client, vols, last) for g in groups))


if __name__ == "__main__":
    asyncio.run(main())
