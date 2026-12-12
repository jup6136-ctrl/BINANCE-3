# Binance Volume Alerts (personal)

Escanea todos los pares spot de Binance contra USDT y te envía una alerta **a tu Telegram personal** cuando una vela cerrada combina:

- volumen mayor o igual a `VOL_RATIO` veces el promedio de las últimas `WINDOW` velas,
- una subida mínima de `MIN_MOVE` en la vela,
- un volumen mínimo en USDT de `MIN_QUOTE_VOL` (filtra pares muy ilíquidos).

No compra ni vende. No publica nada en ningún canal. Tú decides si haces algo.

## Puesta en marcha

1. Crea el bot con @BotFather en Telegram y guarda el token.
2. Escribe a tu bot una vez y obtén tu chat ID (por ejemplo con @userinfobot).
3. Sube esta carpeta a un repositorio de GitHub (sin `.env`).
4. En Railway: New Project → Deploy from GitHub repo.
5. En Variables, añade `TELEGRAM_TOKEN` y `TELEGRAM_CHAT_ID` (el resto es opcional, ver `.env.example`).
6. Railway detecta el `Procfile` y ejecuta `worker: python bot.py`. Revisa los logs.

## Dos señales

- **⚡ TEMPRANA**: salta dentro de la vela de 1m en cuanto cumple volumen y subida. Llega antes, con más falsas.
- **CIERRE**: la de siempre, con la vela cerrada.

Con `ALERT_MODE=ambas` (por defecto) recibes la temprana y, al cerrar la vela, `✔ CONFIRMADA` o
`✖ NO CONFIRMADA`. `ALERT_MODE=temprana` o `cierre` deja solo una.

## Seguimientos

A los `FOLLOWUPS` minutos (15 y 60) te dice qué habría pasado con cada señal, entrando
`ENTRY_DELAY_SEC` segundos después de recibir el aviso y restando `COST_PCT`. El acumulado vive en
memoria y se pone a cero al reiniciar; `python winrate_bot.py chat.txt` lo recalcula desde el chat.

Con `ONLY_BINGX=1` solo escanea pares con perpetuo USDT en BingX.

## Backtest (en tu ordenador)

```
pip install -r requirements.txt
python backtest.py --max-pares 50      # prueba rápida
python backtest.py --dias 14 --optimizar
```

Mira la sección **Conclusión**: si no hay ventaja en los dos tramos, no operes la señal.

## Notas

- Si ves errores 451 o 403 de Binance, el servidor de Railway puede estar en una región bloqueada. Prueba otra región en la configuración del servicio.
- Con muchos pares, el volumen de alertas puede ser alto. Sube `VOL_RATIO`, `MIN_QUOTE_VOL` o `COOLDOWN` si recibes demasiadas.
- Para operar, usa tu propia plataforma manualmente. Este proyecto no contiene lógica de trading.
- Las alertas no son recomendaciones de inversión. Muchos picos de volumen son falsos o llegan tarde. Revisa cuántas alertas habrían sido útiles antes de confiar en ellas.
