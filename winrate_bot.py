#!/usr/bin/env python3
"""
Calcula el winrate del bot a partir de los mensajes SEGUIMIENTO de tu chat de Telegram,
comparando la señal TEMPRANA con la de CIERRE y viendo qué filtros ayudan.

Uso:
    python winrate_bot.py chat.txt
    python winrate_bot.py chat.txt --coste 0.1      # coste ida y vuelta en % (comisiones + slippage)

chat.txt = texto copiado de Telegram (selecciona los mensajes del bot, copia y pega en un .txt).
Si pegas el mismo mensaje dos veces, se cuenta una sola vez.
Los seguimientos del bot antiguo salen aparte como ANTIGUA (medían la entrada de otra forma).
No necesita internet ni dependencias.
"""
import argparse
import math
import re
import statistics as st
from collections import defaultdict
from datetime import datetime

FECHA = re.compile(r"\[(\d{1,2}/\d{1,2}/\d{4} \d{1,2}:\d{2})\]")
CABECERA = re.compile(r"[^\n]*?SEGUIMIENTO (\d+)m - (\S+?)/(\S+)")
BLOQUE = re.compile(
    r"(?:\[(TEMPRANA|CIERRE)\] vol ([\d.]+)x \| vela ([+-][\d.]+)% \| compras (\d+)% \| seg (\d+)[ \t]*\n)?"
    r"Entrada: ([\d.eE+-]+) -> Ahora: ([\d.eE+-]+) \([+-][\d.]+%\)[ \t]*\n"
    r"Máximo: ([+-][\d.]+)% \| Mínimo: ([+-][\d.]+)%"
)
ORDEN = {"TEMPRANA": 0, "CIERRE": 1, "ANTIGUA": 2}


def leer(path):
    texto = open(path, encoding="utf-8").read()
    fechas = list(FECHA.finditer(texto))
    vistos, filas = set(), []
    for i, f in enumerate(fechas):
        fin = fechas[i + 1].start() if i + 1 < len(fechas) else len(texto)
        mensaje = texto[f.end():fin]
        cab = CABECERA.match(mensaje)
        if not cab:
            continue
        hora, h, base, quote = f.group(1), int(cab.group(1)), cab.group(2), cab.group(3)
        for tipo, vol, vela, compras, seg, entrada, ahora, mx, mn in BLOQUE.findall(mensaje):
            tipo = tipo or "ANTIGUA"
            clave = (hora, h, base, tipo)
            if clave in vistos:
                continue
            vistos.add(clave)
            filas.append({
                "hora": hora, "dt": datetime.strptime(hora, "%d/%m/%Y %H:%M"),
                "h": h, "par": f"{base}/{quote}", "tipo": tipo,
                "r": float(ahora) / float(entrada) - 1, "mx": float(mx) / 100, "mn": float(mn) / 100,
                "vol": float(vol) if vol else None, "vela": float(vela) / 100 if vela else None,
                "compras": int(compras) if compras else None,
            })
    return filas


def wilson(wins, n, z=1.96):
    """Intervalo de confianza 95% del winrate (importante con pocas operaciones)."""
    if n == 0:
        return 0.0, 0.0
    p = wins / n
    den = 1 + z * z / n
    centro = (p + z * z / (2 * n)) / den
    mitad = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / den
    return max(0.0, centro - mitad), min(1.0, centro + mitad)


def lado(rs, signo, coste):
    """Estadísticas de un lado (signo +1 long, -1 short), netas de coste."""
    nets = [signo * r - coste for r in rs]
    gan = [x for x in nets if x > 0]
    per = [x for x in nets if x <= 0]
    lo, hi = wilson(len(gan), len(nets))
    return {
        "wr": len(gan) / len(nets), "lo": lo, "hi": hi,
        "media": st.mean(nets), "total": sum(nets),
        "gan_med": st.mean(gan) if gan else 0.0,
        "per_med": st.mean(per) if per else 0.0,
        "peor": min(nets),
    }


def pc(x, signo=True):
    return f"{x * 100:+.2f}%" if signo else f"{x * 100:.0f}%"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("archivo")
    ap.add_argument("--coste", type=float, default=0.2, help="comisiones+slippage ida y vuelta, en %% (def. 0.2)")
    a = ap.parse_args()
    coste = a.coste / 100

    filas = leer(a.archivo)
    if not filas:
        print("No encontré mensajes SEGUIMIENTO en el archivo. ¿Pegaste los del bot con el formato original?")
        return

    print(f"Seguimientos leídos: {len(filas)}   |   coste ida y vuelta: {a.coste:.2f}%")
    for h in sorted({f["h"] for f in filas}):
        for tipo in sorted({f["tipo"] for f in filas if f["h"] == h}, key=ORDEN.get):
            rs = [f["r"] for f in filas if f["h"] == h and f["tipo"] == tipo]
            n = len(rs)
            print(f"\n=== {tipo} a los {h} min  (N = {n}) ===")
            print(f"Movimiento medio: {pc(st.mean(rs))}   mediana: {pc(st.median(rs))}")
            for nombre, signo in (("LONG ", 1), ("SHORT", -1)):
                s = lado(rs, signo, coste)
                print(
                    f"{nombre}  winrate {pc(s['wr'], False)} (IC95% {pc(s['lo'], False)}-{pc(s['hi'], False)})"
                    f" | media neta por op. {pc(s['media'])} | suma {pc(s['total'])}"
                    f" | gana de media {pc(s['gan_med'])}, pierde de media {pc(s['per_med'])} | peor {pc(s['peor'])}"
                )
            if n < 30:
                print("  OJO: con tan pocas operaciones el winrate no es fiable; mira el intervalo (IC95%).")

    con_datos = [f for f in filas if f["vol"] is not None]
    if con_datos:
        print("\n=== Filtros (media neta long / short) ===")
        filtros = [("compras ≥ 60%", lambda f: f["compras"] >= 60), ("compras < 60%", lambda f: f["compras"] < 60),
                   ("volumen ≥ 8x", lambda f: f["vol"] >= 8), ("volumen < 8x", lambda f: f["vol"] < 8),
                   ("vela ≥ 4%", lambda f: f["vela"] >= 0.04), ("vela < 4%", lambda f: f["vela"] < 0.04)]
        for h in sorted({f["h"] for f in con_datos}):
            for tipo in ("TEMPRANA", "CIERRE"):
                for nombre, fn in filtros:
                    rs = [f["r"] for f in con_datos if f["h"] == h and f["tipo"] == tipo and fn(f)]
                    if rs:
                        print(f"  {h:>3}m {tipo:<9}{nombre:<15} N={len(rs):<5}"
                              f"long {pc(st.mean(rs) - coste)}   short {pc(-st.mean(rs) - coste)}")
        print("  Con pocas señales por grupo las diferencias son casualidad: no ajustes nada con menos de ~100.")

    print("\nOperaciones:")
    for f in sorted(filas, key=lambda x: (x["dt"], x["h"], ORDEN[x["tipo"]])):
        print(f"  {f['hora']:<17}{f['h']:>3}m  {f['tipo']:<9}{f['par']:<14}{pc(f['r']):>9}"
              f"   (máx {pc(f['mx'])}, mín {pc(f['mn'])})")

    pares = defaultdict(list)
    for f in filas:
        if f["h"] == min(x["h"] for x in filas):
            pares[f["par"]].append(f["r"])
    if any(len(v) > 1 for v in pares.values()):
        print("\nPor par (si uno repite mucho, domina el resultado):")
        for par, v in sorted(pares.items(), key=lambda kv: -len(kv[1])):
            print(f"  {par:<14} {len(v)} seguim.   movimiento medio {pc(st.mean(v))}")

    print(
        "\nNotas: 'gana' = rendimiento neto > 0 al cerrar a ese plazo, sin stop. Una operación puede ir muy en "
        "contra antes de cerrar a favor (mira 'máx/mín'); con stop el winrate real sería menor."
    )


if __name__ == "__main__":
    main()
