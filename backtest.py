#!/usr/bin/env python3
"""
Backtest de las dos señales del bot (TEMPRANA y CIERRE) con histórico real de Binance.
Te dice, antes de arriesgar dinero, si long o short ganan después de cada señal.

Uso (en tu ordenador, en la misma carpeta que bot.py):
    pip install -r requirements.txt
    python backtest.py                      # últimos 7 días
    python backtest.py --dias 14 --optimizar
    python backtest.py --max-pares 50       # prueba rápida

Lee las mismas variables de entorno que el bot (VOL_RATIO, MIN_MOVE, ...). No necesita token.

Límites (inflan o deforman el resultado, tenlos presentes):
  - Solo pares que existen HOY (los retirados no cuentan) y filtro de BingX de hoy.
  - Precios spot de Binance; tú operas el perpetuo de BingX y no se descuenta funding.
  - La TEMPRANA se reconstruye con velas de 1 s muestreadas cada 2 s, como el stream en vivo.
  - La salida se toma al cierre de la vela de 1m que contiene el plazo (hasta 59 s después).
  - Las señales llegan a rachas (mercado entero), así que los intervalos de confianza son optimistas.
"""
import argparse
import asyncio
import collections
import csv
import math
import random
import statistics as st
import time

import httpx

import bot
from evaluar_alertas import simular

MIN = 60_000
DIA = 1440 * MIN
TIPOS = ("TEMPRANA", "CIERRE")


class Binance:
    """Peticiones REST con control del límite de peso de Binance (6000/min)."""

    def __init__(self, client, concurrencia=8):
        self.client = client
        self.sem = asyncio.Semaphore(concurrencia)
        self.pausa_hasta = 0.0
        self.fallos = 0

    async def velas(self, symbol, interval, start_ms, end_ms=None, limit=1000):
        params = {"symbol": symbol, "interval": interval, "startTime": start_ms, "limit": limit}
        if end_ms is not None:
            params["endTime"] = end_ms
        for intento in range(5):
            for host in bot.BINANCE_HOSTS:
                espera = self.pausa_hasta - time.time()
                if espera > 0:
                    await asyncio.sleep(espera)
                try:
                    async with self.sem:
                        r = await self.client.get(f"{host}/api/v3/klines", params=params, timeout=20)
                except httpx.HTTPError:
                    continue
                if int(r.headers.get("x-mbx-used-weight-1m", 0)) > 4500:
                    self.pausa_hasta = max(self.pausa_hasta, (time.time() // 60 + 1) * 60 + 1)
                if r.status_code in (418, 429):
                    self.pausa_hasta = time.time() + int(r.headers.get("Retry-After", 60))
                    continue
                if r.status_code == 200:
                    return r.json()
            await asyncio.sleep(2 * (intento + 1))
        self.fallos += 1
        return None


async def historico(api, symbol, ini, fin):
    out, desde = [], ini
    while desde < fin:
        lote = await api.velas(symbol, "1m", desde, fin)
        if lote is None:
            return None
        if not lote:
            break
        out += lote
        desde = lote[-1][0] + MIN
        if len(lote) < 1000:
            break
    return out


async def analizar(api, symbol, ini, fin, combos, args):
    """Todas las señales de un par, para cada combinación (ratio, subida)."""
    velas = await historico(api, symbol, ini - bot.WINDOW * MIN, fin)
    if not velas:
        return []
    qvs = [float(c[7]) for c in velas]
    pref = [0.0]
    for q in qvs:
        pref.append(pref[-1] + q)
    cache = {}

    async def segundos(t_open):
        """180 velas de 1 s desde t_open: sirven para reconstruir la vela y fijar la entrada."""
        if t_open not in cache:
            cache[t_open] = await api.velas(symbol, "1s", t_open, t_open + 3 * MIN - 1, 180)
        return cache[t_open]

    maxh = max(bot.FOLLOWUPS)
    cooldown = bot.COOLDOWN * 1000
    filas = []

    async def evaluar(i, tipo, combo, t_det, meta):
        t_open = velas[i][0]
        bloque = await segundos(t_open)
        if not bloque:
            return
        t0 = t_det + args.retraso * 1000
        s0 = t0 // 1000 * 1000
        antes = [s for s in bloque if s[0] <= s0]
        if not antes:
            return
        entry = float(antes[-1][4])
        camino = [s for s in bloque if s[0] > s0]
        for c in velas[i + 1: i + maxh + 6]:
            if c[0] >= t_open + 3 * MIN:
                camino.append(c)
        fila = {"symbol": symbol, "t": t_det, "tipo": tipo, "ratio_min": combo[0], "move_min": combo[1],
                "vol": meta[0], "vela": meta[1], "compras": meta[2], "seg": meta[3], "entrada": entry}
        for h in bot.FOLLOWUPS:
            tramo = [c for c in camino if c[0] <= t0 + h * MIN]
            if not tramo:
                return
            fila[f"r{h}"] = float(tramo[-1][4]) / entry - 1
        r_final = fila[f"r{maxh}"]
        fila["long_tpsl"] = simular(tramo, entry, 1, args.tp / 100, args.sl / 100, r_final)
        fila["short_tpsl"] = simular(tramo, entry, -1, args.tp / 100, args.sl / 100, r_final)
        filas.append(fila)

    for combo in combos:
        ratio_min, move_min = combo
        ultimo_e = ultimo_c = -10 ** 18
        for i in range(bot.WINDOW, len(velas)):
            c = velas[i]
            t_open = c[0]
            if t_open < ini or t_open + (maxh + 5) * MIN > fin:   # sin recorrido completo
                continue
            avg = (pref[i] - pref[i - bot.WINDOW]) / bot.WINDOW
            o = float(c[1])
            # condición necesaria para ambas: si ni el máximo ni el volumen total llegan, no hubo señal
            if not bot.medir(avg, o, float(c[2]), qvs[i], ratio_min, move_min):
                continue

            previo_e = ultimo_e
            if t_open + MIN - ultimo_e > cooldown:
                bloque = await segundos(t_open)
                acc = compras = 0.0
                for s in bloque or []:
                    sec = (s[0] - t_open) // 1000 + 1
                    if sec > 60:
                        break
                    acc += float(s[7])
                    compras += float(s[10])
                    if sec % 2 or t_open + sec * 1000 - ultimo_e <= cooldown:
                        continue
                    m = bot.medir(avg, o, float(s[4]), acc, ratio_min, move_min)
                    if m:
                        ultimo_e = t_open + sec * 1000
                        meta = (m[0], m[1], compras / acc * 100, sec)
                        await evaluar(i, "TEMPRANA", combo, ultimo_e, meta)
                        break

            m = bot.medir(avg, o, float(c[4]), qvs[i], ratio_min, move_min)
            t_cierre = t_open + MIN
            if m and t_cierre - ultimo_c > cooldown:
                ultimo_c = t_cierre
                meta = (m[0], m[1], float(c[10]) / qvs[i] * 100, 60)
                await evaluar(i, "CIERRE", combo, t_cierre, meta)
                # igual que el bot en vivo: si solo cumplió al cierre, también cuenta como temprana
                if ultimo_e == previo_e and t_cierre - ultimo_e > cooldown:
                    ultimo_e = t_cierre
                    await evaluar(i, "TEMPRANA", combo, t_cierre, meta)
    return filas


def estad(rs, signo, coste):
    """(n, % gana, media neta, margen 95%)"""
    nets = [signo * r - coste for r in rs]
    n = len(nets)
    margen = 1.96 * st.stdev(nets) / math.sqrt(n) if n > 1 else float("inf")
    return n, sum(x > 0 for x in nets) / n * 100, st.mean(nets), margen


def pct(x):
    return "   -   " if x is None else f"{x * 100:+.2f}%"


def informe(filas, corte, args):
    coste = args.coste / 100
    hay_ventaja = []
    print("\n=== Resultado neto por señal ===")
    print("'1er tramo' = primeros 2/3 del periodo, '2º tramo' = último tercio (comprueba que se repite)\n")
    print(f"{'Señal':<9}{'Plazo':>6}{'N':>6}  {'Lado':<6}{'%Gana':>6}{'Media neta':>12}{'±95%':>8}"
          f"{'1er tramo':>11}{'2º tramo':>10}")
    for tipo in TIPOS:
        for h in bot.FOLLOWUPS:
            sub = [f for f in filas if f["tipo"] == tipo]
            if not sub:
                continue
            for lado, signo in (("long", 1), ("short", -1)):
                n, gana, media, margen = estad([f[f"r{h}"] for f in sub], signo, coste)
                a = [f[f"r{h}"] for f in sub if f["t"] < corte]
                b = [f[f"r{h}"] for f in sub if f["t"] >= corte]
                ma = estad(a, signo, coste)[2] if a else None
                mb = estad(b, signo, coste)[2] if b else None
                print(f"{tipo:<9}{str(h) + 'm':>6}{n:>6}  {lado:<6}{gana:>5.0f}%{pct(media):>12}"
                      f"{margen * 100:>7.2f}%{pct(ma):>11}{pct(mb):>10}")
                if n >= 100 and media - margen > 0 and ma is not None and mb is not None and ma > 0 and mb > 0:
                    hay_ventaja.append(f"{tipo} {lado} a {h}m: {media * 100:+.2f}% por operación (n={n})")

    print(f"\n=== Con TP {args.tp:g}% / SL {args.sl:g}% (máx. {max(bot.FOLLOWUPS)} min) ===")
    for tipo in TIPOS:
        sub = [f for f in filas if f["tipo"] == tipo]
        for lado in ("long", "short"):
            if sub:
                nets = [f[f"{lado}_tpsl"] - coste for f in sub]
                print(f"{tipo:<9}{lado:<6} N={len(nets):<6} gana {sum(x > 0 for x in nets) / len(nets) * 100:.0f}%"
                      f"   media neta {st.mean(nets) * 100:+.2f}%")

    h = bot.FOLLOWUPS[0]
    print(f"\n=== ¿Ayuda algún filtro? (a {h} min, media neta) ===")
    filtros = [("compras ≥ 60%", lambda f: f["compras"] >= 60), ("compras < 60%", lambda f: f["compras"] < 60),
               ("volumen ≥ 8x", lambda f: f["vol"] >= 8), ("volumen < 8x", lambda f: f["vol"] < 8),
               ("vela ≥ 4%", lambda f: f["vela"] >= 0.04), ("vela < 4%", lambda f: f["vela"] < 0.04)]
    for tipo in TIPOS:
        for nombre, fn in filtros:
            rs = [f[f"r{h}"] for f in filas if f["tipo"] == tipo and fn(f)]
            if rs:
                print(f"{tipo:<9}{nombre:<15} N={len(rs):<6} long {pct(estad(rs, 1, coste)[2])}"
                      f"   short {pct(estad(rs, -1, coste)[2])}")

    print("\n=== Conclusión ===")
    if hay_ventaja:
        print("Con ventaja en los dos tramos y por encima del margen de error:")
        for v in hay_ventaja:
            print("  -", v)
        print("Antes de meter dinero, repítelo con otro periodo (--dias distinto).")
    else:
        print("NINGUNA combinación muestra una ventaja demostrada en este periodo (tras costes).")
        print("No operes la señal tal cual; prueba --optimizar o más días.")


def optimizar(todas, corte, args):
    """Elige en el 1er tramo y comprueba en el 2º: solo vale lo que aguanta fuera de muestra."""
    coste = args.coste / 100
    grupos = collections.defaultdict(list)
    for f in todas:
        grupos[(f["ratio_min"], f["move_min"], f["tipo"])].append(f)
    res = []
    for (ratio, move, tipo), sub in grupos.items():
        for h in bot.FOLLOWUPS:
            for lado, signo in (("long", 1), ("short", -1)):
                a = [f[f"r{h}"] for f in sub if f["t"] < corte]
                b = [f[f"r{h}"] for f in sub if f["t"] >= corte]
                if len(a) >= 50 and b:
                    res.append((estad(a, signo, coste)[2], len(a), estad(b, signo, coste)[2], len(b),
                                ratio, move, tipo, h, lado))
    print("\n=== Optimización: las 5 mejores del 1er tramo y qué hicieron en el 2º ===")
    if not res:
        print("Pocas señales (menos de 50 por combinación): usa más días.")
        return
    for ma, na, mb, nb, ratio, move, tipo, h, lado in sorted(res, reverse=True)[:5]:
        print(f"VOL_RATIO={ratio:g} MIN_MOVE={move:g}  {tipo:<9}{lado:<6}{h}m   "
              f"1er tramo {pct(ma)} (n={na})   2º tramo {pct(mb)} (n={nb})")
    print("Si la columna del 2º tramo es negativa, ese ajuste era casualidad.")


async def run(client, args):
    symbols = await bot.fetch_symbols(client)
    if bot.ONLY_BINGX and bot.QUOTE == "USDT":
        bases = await bot.fetch_bingx_bases(client)
        if bases:
            symbols = [s for s in symbols if bot.base_of(s) in bases]
        else:
            print("No pude leer BingX: uso todos los pares de Binance.")
    if args.max_pares and len(symbols) > args.max_pares:
        symbols = random.Random(0).sample(symbols, args.max_pares)

    base = (bot.VOL_RATIO, bot.MIN_MOVE)
    combos = [base]
    if args.optimizar:
        combos += [(r, m) for r in (3.0, 5.0, 8.0) for m in (0.02, 0.03, 0.05) if (r, m) != base]

    fin = int(time.time() * 1000) // MIN * MIN
    ini = fin - args.dias * DIA
    api = Binance(client)
    turno = asyncio.Semaphore(4)
    todas, hechos = [], 0

    async def uno(s):
        nonlocal hechos
        async with turno:
            todas.extend(await analizar(api, s, ini, fin, combos, args))
        hechos += 1
        if hechos % 25 == 0 or hechos == len(symbols):
            print(f"  {hechos}/{len(symbols)} pares", flush=True)

    print(f"Descargando {args.dias} días de {len(symbols)} pares (puede tardar varios minutos)...")
    await asyncio.gather(*(uno(s) for s in symbols))
    if api.fallos:
        print(f"AVISO: {api.fallos} peticiones fallaron; faltan datos.")

    filas = [f for f in todas if (f["ratio_min"], f["move_min"]) == base]
    if not filas:
        print("No hubo ninguna señal (¿Binance accesible desde tu red?).")
        return todas
    filas.sort(key=lambda f: f["t"])
    with open(args.salida, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(filas[0]))
        w.writeheader()
        w.writerows(filas)

    corte = ini + (fin - ini) * 2 // 3
    print(f"\nUmbrales: VOL_RATIO={base[0]:g} MIN_MOVE={base[1]:g} | entrada = señal + {args.retraso} s "
          f"| coste {args.coste:g}%")
    informe(filas, corte, args)
    if args.optimizar:
        optimizar(todas, corte, args)
    print(f"\nDetalle de cada señal en {args.salida}")
    return todas


def parser():
    ap = argparse.ArgumentParser(description="Backtest de las señales TEMPRANA y CIERRE")
    ap.add_argument("--dias", type=int, default=7)
    ap.add_argument("--max-pares", type=int, default=0, help="0 = todos")
    ap.add_argument("--retraso", type=int, default=bot.ENTRY_DELAY, help="segundos entre la señal y tu entrada (0-120)")
    ap.add_argument("--coste", type=float, default=bot.COST * 100, help="comisiones+slippage ida y vuelta, en %%")
    ap.add_argument("--tp", type=float, default=2.0)
    ap.add_argument("--sl", type=float, default=1.0)
    ap.add_argument("--optimizar", action="store_true", help="prueba otros VOL_RATIO / MIN_MOVE")
    ap.add_argument("--salida", default="backtest_senales.csv")
    return ap


async def main():
    args = parser().parse_args()
    if not 0 <= args.retraso <= 120:
        raise SystemExit("--retraso debe estar entre 0 y 120 segundos")
    async with httpx.AsyncClient() as client:
        await run(client, args)


if __name__ == "__main__":
    asyncio.run(main())
