#!/usr/bin/env python3
"""
Evalúa qué pasó DESPUÉS de cada alerta del bot: ¿habría ganado más un long o un short?

Uso:
    pip install httpx tzdata
    python evaluar_alertas.py alertas.txt
    python evaluar_alertas.py alertas.txt --coste 0.2 --tp 2 --sl 1 --tz Europe/Madrid

alertas.txt = el texto copiado de Telegram, con el formato:
    [10/12/2026 15:31] BINANCE: MUB/USDT (1m)
    ...

Supuestos (léelos, cambian el resultado):
  - Entras --retraso minutos después del cierre de la vela de la alerta (def. 1, como el bot). 0 = al cierre.
  - --coste = comisiones + slippage de ida y vuelta, en %. Spot Binance ~0.2% sin BNB.
    En pares ilíquidos el slippage real puede ser mayor.
  - TP/SL: si en una misma vela se tocan ambos, se asume que saltó primero el SL (conservador).
  - Un short NO existe en spot: necesitarías futuros/margen, y no todos los pares lo tienen.
"""
import argparse
import csv
import re
import statistics as st
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import httpx

HOSTS = ["https://api.binance.com", "https://data-api.binance.vision"]
HORIZONTES = [5, 15, 30, 60]  # minutos después de la alerta
HEADER = re.compile(
    r"\[(\d{1,2})/(\d{1,2})/(\d{4}) (\d{1,2}):(\d{2})\][^:\n]*:\s*([A-Z0-9]+)/([A-Z0-9]+) \(\w+\)"
)


def leer_alertas(path, tz):
    texto = open(path, encoding="utf-8").read()
    zona = ZoneInfo(tz)
    out, vistas = [], set()
    for d, m, y, hh, mm, base, quote in HEADER.findall(texto):
        if (d, m, y, hh, mm, base, quote) in vistas:   # mensaje pegado dos veces
            continue
        vistas.add((d, m, y, hh, mm, base, quote))
        dt = datetime(int(y), int(m), int(d), int(hh), int(mm), tzinfo=zona)
        alert_ms = int(dt.timestamp()) * 1000
        out.append({
            "hora": dt.strftime("%d/%m %H:%M"),
            "symbol": base + quote,
            # la alerta llega al cerrar la vela: esa vela abrió 1 minuto antes
            "signal_ms": alert_ms - 60_000,
        })
    return out


def pedir_velas(client, symbol, start_ms, limite):
    """Devuelve {open_time_ms: vela} o None si no se pudo."""
    for host in HOSTS:
        try:
            r = client.get(
                f"{host}/api/v3/klines",
                params={"symbol": symbol, "interval": "1m", "startTime": start_ms, "limit": limite},
                timeout=15,
            )
        except httpx.HTTPError:
            continue
        if r.status_code == 200:
            return {int(c[0]): c for c in r.json()}
    return None


def simular(fut, entry, lado, tp, sl, r_final):
    """Retorno bruto del lado (+1 long, -1 short) con TP/SL; si no toca ninguno, sale a tiempo."""
    for c in fut:
        hi, lo = float(c[2]) / entry - 1, float(c[3]) / entry - 1
        if lado == 1:
            if lo <= -sl:
                return -sl
            if hi >= tp:
                return tp
        else:
            if hi >= sl:
                return -sl
            if lo <= -tp:
                return tp
    return r_final * lado


def evaluar(velas, s, tp, sl, ahora_ms=None):
    sig = velas.get(s)
    if sig is None:
        return None
    ahora = ahora_ms or time.time() * 1000
    entry = float(sig[4])
    maxh = max(HORIZONTES)

    def cierre(h):
        k = max(k for k in velas if k <= s + 60_000 * h)
        return float(velas[k][4])

    row = {"entry": entry}
    for h in HORIZONTES:
        row[f"r{h}"] = cierre(h) / entry - 1 if ahora >= s + 60_000 * (h + 1) else None

    if ahora >= s + 60_000 * (maxh + 1):
        fut = [velas[k] for k in sorted(velas) if s < k <= s + 60_000 * maxh]
        row["mfe"] = max((float(c[2]) for c in fut), default=entry) / entry - 1
        row["mae"] = min((float(c[3]) for c in fut), default=entry) / entry - 1
        r_final = cierre(maxh) / entry - 1
        row["long_tpsl"] = simular(fut, entry, 1, tp, sl, r_final)
        row["short_tpsl"] = simular(fut, entry, -1, tp, sl, r_final)
    return row


def p(x):
    return f"{x * 100:+.2f}%"


def resumen(filas, coste, tp, sl):
    print(f"\nAlertas evaluadas: {len(filas)}   |   coste ida y vuelta: {coste * 100:.2f}%")
    if len(filas) < 100:
        print("OJO: con menos de ~100 alertas el resultado es ruido; no saques conclusiones firmes.")

    print("\nA) Salida a tiempo fijo (plazos contados desde tu entrada)")
    print(f"{'Plazo':>6} {'N':>4} {'Mediana':>9} {'Media':>9} {'%Long gana':>11} {'%Short gana':>12} {'Long neto':>10} {'Short neto':>11}")
    for h in HORIZONTES:
        rs = [f[f"r{h}"] for f in filas if f.get(f"r{h}") is not None]
        if not rs:
            continue
        n = len(rs)
        media = st.mean(rs)
        print(
            f"{str(h) + 'm':>6} {n:>4} {p(st.median(rs)):>9} {p(media):>9} "
            f"{sum(r - coste > 0 for r in rs) / n * 100:>10.0f}% {sum(-r - coste > 0 for r in rs) / n * 100:>11.0f}% "
            f"{p(media - coste):>10} {p(-media - coste):>11}"
        )

    comp = [f for f in filas if "long_tpsl" in f]
    if comp:
        print(f"\nB) Con TP {tp * 100:.1f}% / SL {sl * 100:.1f}% (máx. 60 min, luego sale a mercado)")
        for nombre, clave in (("Long", "long_tpsl"), ("Short", "short_tpsl")):
            rs = [f[clave] for f in comp]
            n = len(rs)
            print(
                f"  {nombre:<5} N={n}  gana={sum(r - coste > 0 for r in rs) / n * 100:.0f}%  "
                f"expectativa neta por operación={p(st.mean(rs) - coste)}"
            )
        print(
            f"\nC) Recorrido en 60 min (mediana): máximo a favor del long {p(st.median(f['mfe'] for f in comp))}, "
            f"máximo en contra {p(st.median(f['mae'] for f in comp))}"
        )
    print("\n'neto' = después de comisiones/slippage. Si ambos lados son negativos, la señal sola no da ventaja.")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("archivo")
    ap.add_argument("--tz", default="Europe/Madrid", help="zona horaria de las horas del chat")
    ap.add_argument("--retraso", type=int, default=1, help="minutos entre la señal y tu entrada")
    ap.add_argument("--coste", type=float, default=0.2, help="comisiones+slippage ida y vuelta, en %%")
    ap.add_argument("--tp", type=float, default=2.0, help="take profit en %%")
    ap.add_argument("--sl", type=float, default=1.0, help="stop loss en %%")
    a = ap.parse_args()
    coste, tp, sl = a.coste / 100, a.tp / 100, a.sl / 100

    alertas = leer_alertas(a.archivo, a.tz)
    print(f"{len(alertas)} alertas leídas de {a.archivo}")
    filas, fallos = [], 0
    with httpx.Client() as client:
        for al in alertas:
            entrada_ms = al["signal_ms"] + 60_000 * a.retraso
            velas = pedir_velas(client, al["symbol"], al["signal_ms"], max(HORIZONTES) + 2 + a.retraso)
            row = evaluar(velas, entrada_ms, tp, sl) if velas else None
            if row is None:
                fallos += 1
                print(f"  sin datos: {al['symbol']} {al['hora']}")
                continue
            row.update(hora=al["hora"], symbol=al["symbol"])
            filas.append(row)
            time.sleep(0.1)

    if not filas:
        print("No se pudo evaluar ninguna alerta (¿Binance bloqueado en tu país/red? ¿formato del archivo?).")
        return
    if fallos:
        print(f"{fallos} alertas descartadas por falta de datos")

    print(f"\n{'Hora':<12}{'Par':<12}{'Entrada':>12}{'+5m':>9}{'+15m':>9}{'+30m':>9}{'+60m':>9}")
    for f in filas:
        cols = "".join(f"{(p(f[f'r{h}']) if f.get(f'r{h}') is not None else '-'):>9}" for h in HORIZONTES)
        print(f"{f['hora']:<12}{f['symbol']:<12}{f['entry']:>12.6g}{cols}")

    resumen(filas, coste, tp, sl)

    campos = ["hora", "symbol", "entry"] + [f"r{h}" for h in HORIZONTES] + ["mfe", "mae", "long_tpsl", "short_tpsl"]
    with open("resultados.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=campos, extrasaction="ignore")
        w.writeheader()
        w.writerows(filas)
    print("\nDetalle guardado en resultados.csv")


if __name__ == "__main__":
    main()
