# Binance Volume + Sentiment Alerts (completo)

Bot personal que combina:

1. **Alertas de volumen** en todos los pares spot USDT de Binance
2. **Fear & Greed Index** (alertas independientes + contexto en volumen)
3. **Long/Short Ratio** de los top N futuros más líquidos
4. **Funding Rate extremo** de **TODOS** los perpetuos USDT-M de Binance

No ejecuta órdenes. Solo te avisa por Telegram para que decidas tú.

## Características principales

- Notificaciones no bloqueantes
- Precarga de historial → alertas desde el primer minuto
- Filtro por liquidez 24h
- Funding de todos los perpetuos en una sola llamada (`/premiumIndex`)
- Long/Short limitado a los top N por volumen (por defecto 50) para no saturar rate limits
- Cooldowns independientes por tipo de alerta

## Puesta en marcha (Railway)

1. Crea el bot con @BotFather y guarda el token.
2. Obtén tu chat ID (escribe al bot y usa @userinfobot).
3. Sube esta carpeta a un repositorio de GitHub (sin `.env`).
4. Railway → New Project → Deploy from GitHub.
5. Añade las variables `TELEGRAM_TOKEN` y `TELEGRAM_CHAT_ID`.
6. Railway detecta el `Procfile` y ejecuta el worker.

## Variables importantes (opcionales)

### Volumen
| Variable | Default | Descripción |
|----------|---------|-------------|
| `VOL_RATIO` | 3 | Multiplicador de volumen vs promedio |
| `MIN_MOVE` | 0.02 | Subida mínima de la vela (2%) |
| `MIN_QUOTE_VOL` | 50000 | Volumen mínimo en USDT |
| `COOLDOWN` | 900 | Segundos entre alertas del mismo par |

### Sentimiento
| Variable | Default | Descripción |
|----------|---------|-------------|
| `FNG_EXTREME_FEAR` | 25 | Umbral Extreme Fear |
| `FNG_EXTREME_GREED` | 75 | Umbral Extreme Greed |
| `LS_TOP_N` | 50 | Cuántos futuros monitorear en Long/Short |
| `LS_LONG_THRESHOLD` | 0.70 | % long extremo |
| `LS_SHORT_THRESHOLD` | 0.70 | % short extremo |
| `FUNDING_THRESHOLD` | 0.001 | Funding extremo (±0.1%) |
| `FUNDING_COOLDOWN` | 7200 | Cooldown por símbolo (2 h) |

## Notas

- Funding se obtiene de **todos** los perpetuos USDT-M de una sola vez.
- Long/Short se limita a los top N por volumen para respetar rate limits y mantener calidad de señal.
- Si Railway está en región bloqueada por Binance (errores 451/403), cambia la región del servicio.
- Las alertas no son recomendaciones de inversión.
