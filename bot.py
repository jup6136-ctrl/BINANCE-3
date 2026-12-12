"""
Escáner personal de volumen en Binance (spot) con alertas a tu Telegram.
NO ejecuta órdenes. Solo te avisa para que decidas tú manualmente.

Dos señales, comparables entre sí:
  - TEMPRANA: salta DENTRO de la vela, en cuanto volumen y subida cumplen (Binance actualiza cada ~2 s).
  - CIERRE:   la de siempre, con la vela de 1m ya cerrada.
Después de cada TEMPRANA te dice si la vela CONFIRMÓ al cerrar, y a los 15 y 60 min manda un seguimiento
con lo que habría pasado entrando con cada una (con tu retraso real y descontando comisiones).

ALERT_MODE = ambas (por defecto) | temprana | cierre
"""
import asyncio
import collections
import itertools
import json
import logging
import os
import time
from urllib.parse import quote

import httpx
import websockets

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")
QUOTE = os.environ.get("QUOTE_ASSET", "USDT")
INTERVAL = "1m"
WINDOW = int(os.environ.get("WINDOW", "20"))              # velas de referencia
VOL_RATIO = float(os.environ.get("VOL_RATIO", "3"))       # volumen vs. promedio
MIN_MOVE = float(os.environ.get("MIN_MOVE", "0.02"))      # subida mínima de la vela
MIN_QUOTE_VOL = float(os.environ.get("MIN_QUOTE_VOL", "50000"))  # volumen mínimo en USDT
COOLDOWN = int(os.environ.get("COOLDOWN", "900"))         # segundos entre alertas por par
STREAMS_PER_CONN = int(os.environ.get("STREAMS_PER_CONN", "100"))

# Señal temprana (dentro de la vela). Por defecto usa los mismos umbrales que la de cierre.
ALERT_MODE = os.environ.get("ALERT_MODE", "ambas").strip().lower()
EARLY_VOL_RATIO = float(os.environ.get("EARLY_VOL_RATIO") or VOL_RATIO)
EARLY_MIN_MOVE = float(os.environ.get("EARLY_MIN_MOVE") or MIN_MOVE)

# Seguimiento posterior a cada alerta
FOLLOWUPS = sorted({int(x) for x in os.environ.get("FOLLOWUPS", "15,60").split(",") if x.strip()})  # minutos
ENTRY_DELAY = max(0, int(os.environ.get("ENTRY_DELAY_SEC", "30")))   # lo que tardas en entrar tras recibir el aviso
COST = float(os.environ.get("COST_PCT", "0.2")) / 100     # comisiones + slippage ida y vuelta (%)

# BingX: solo avisar de pares que existan como perpetuo USDT en BingX (así puedes abrir long o short allí)
ONLY_BINGX = os.environ.get("ONLY_BINGX", "1") == "1"
BINGX_CONTRACTS = "https://open-api.bingx.com/openApi/swap/v2/quote/contracts"   # público, sin API key
BINGX_URL = os.environ.get("BINGX_URL", "https://bingx.com/en/perpetual/{base}-USDT/")

BINANCE_HOSTS = ["https://api.binance.com", "https://data-api.binance.vision"]
BINANCE_WS_HOSTS = ["wss://stream.binance.com:9443", "wss://data-stream.binance.vision:443"]
SILENCE_TIMEOUT = 90                     # s sin datos = conexión muerta, se reconecta

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bot")
# httpx escribe cada URL en INFO, y la de Telegram lleva el token dentro
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

SEND_QUEUE = None                        # se crea en main(); las alertas salen antes que los seguimientos
SEQ = itertools.count()                  # orden de llegada dentro de la misma prioridad
STATS = collections.defaultdict(list)    # (tipo, minutos) -> retornos, para el acumulado
BINGX_BASES = None                       # activos con perpetuo USDT en BingX (None = no se pudo leer)
BG_TASKS = set()                         # evita que Python descarte las tareas en segundo plano
LAG_WARNED = 0.0


def spawn(coro):
    task = asyncio.create_task(coro)
    BG_TASKS.add(task)
    task.add_done_callback(BG_TASKS.discard)


def base_of(symbol):
    return symbol[: -len(QUOTE)]


# ---------------------------------------------------------------- Listas de pares

async def fetch_symbols(client):
    for attempt in range(5):
        for host in BINANCE_HOSTS:
            try:
                r = await client.get(f"{host}/api/v3/exchangeInfo", timeout=20)
                r.raise_for_status()
                return [
                    s["symbol"]
                    for s in r.json()["symbols"]
                    if s["status"] == "TRADING"
                    and s["quoteAsset"] == QUOTE
                    and s.get("isSpotTradingAllowed")
                ]
            except Exception as e:
                log.warning("No pude leer exchangeInfo en %s (%s), intento %d", host, e, attempt + 1)
        await asyncio.sleep(10 * (attempt + 1))
    raise RuntimeError("No se pudo obtener la lista de pares de Binance")


async def fetch_bingx_bases(client):
    """Activos con perpetuo USDT en BingX (endpoint público). Devuelve un set, o None si falla."""
    for attempt in range(3):
        try:
            r = await client.get(BINGX_CONTRACTS, params={"timestamp": int(time.time() * 1000)}, timeout=20)
            r.raise_for_status()
            bases = set()
            for c in r.json().get("data") or []:
                sym = c.get("symbol", "")             # BingX usa guion: BARD-USDT
                if sym.endswith("-USDT") and str(c.get("status", 1)) not in ("0", "25"):
                    bases.add(sym[: -len("-USDT")])
            if bases:
                return bases
            log.warning("BingX devolvió una lista vacía")
        except Exception as e:
            log.warning("No pude leer los contratos de BingX (%s), reintento %d", e, attempt + 1)
        await asyncio.sleep(5 * (attempt + 1))
    return None


def bingx_line(base):
    """Línea para la alerta: enlace a BingX si existe el perpetuo, o aviso si no."""
    if not BINGX_BASES:
        return ""
    if base in BINGX_BASES:
        return "BingX: " + BINGX_URL.format(base=quote(base)) + "\n"
    return "BingX: sin perpetuo para este par (no podrías abrir short ahí)\n"


# ---------------------------------------------------------------- Telegram

def notify(text, priority=1, ref_ms=None, ref_label=""):
    """
    Encola un mensaje sin frenar la lectura de Binance. priority 0 = alerta, 1 = resto.
    Devuelve un future con la hora (epoch s) en que se entregó, o None si no se pudo.
    """
    sent = asyncio.get_running_loop().create_future()
    SEND_QUEUE.put_nowait((priority, next(SEQ), text, ref_ms, ref_label, sent))
    return sent


async def send_telegram(client, text, ref_ms=None, ref_label=""):
    for attempt in range(1, 6):
        body = text
        if ref_ms:
            body += f"\nRetraso desde {ref_label}: {max(0, time.time() - ref_ms / 1000):.0f} s"
        try:
            r = await client.post(
                f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
                json={"chat_id": CHAT_ID, "text": body, "disable_web_page_preview": True},
                timeout=10,
            )
        except httpx.HTTPError as e:
            log.warning("Telegram: fallo de red (%s), intento %d", type(e).__name__, attempt)
            await asyncio.sleep(2 * attempt)
            continue
        if r.status_code == 200:
            return True
        if r.status_code == 429:   # Telegram pide esperar
            try:
                wait = r.json()["parameters"]["retry_after"]
            except (ValueError, KeyError, TypeError):
                wait = 5
            log.warning("Telegram limita envíos, espero %ss", wait)
            await asyncio.sleep(wait + 1)
            continue
        if r.status_code >= 500:
            await asyncio.sleep(2 * attempt)
            continue
        # nunca registrar la URL: contiene el token
        log.error("Telegram rechazó el mensaje (%d): %s", r.status_code, r.text[:200])
        return False
    log.error("Mensaje perdido tras 5 intentos: %s", text.splitlines()[0])
    return False


async def telegram_sender(client):
    while True:
        _, _, text, ref_ms, ref_label, sent = await SEND_QUEUE.get()
        ok = False
        try:
            ok = await send_telegram(client, text, ref_ms, ref_label)
        except Exception as e:
            log.error("Error inesperado enviando a Telegram: %s", type(e).__name__)
        finally:
            if not sent.done():
                sent.set_result(time.time() if ok else None)
            SEND_QUEUE.task_done()
        await asyncio.sleep(0.3)


# ---------------------------------------------------------------- Detección

def medir(avg, o, price, qv, ratio_min, move_min, min_qv=None):
    """(ratio, subida, volumen) si se cumplen las condiciones; si no, None. La usa también backtest.py."""
    if o <= 0 or avg <= 0:
        return None
    ratio = qv / avg
    move = (price - o) / o
    if ratio >= ratio_min and move >= move_min and qv >= (MIN_QUOTE_VOL if min_qv is None else min_qv):
        return ratio, move, qv
    return None


def resumen_senal(meta):
    ratio, move, buy, sec = meta
    return f"vol {ratio:.1f}x | vela {move * 100:+.2f}% | compras {buy:.0f}% | seg {sec}"


class Entry:
    def __init__(self, sent, price, meta):
        self.sent, self.price, self.meta = sent, price, meta


class Signal:
    def __init__(self, symbol, candle):
        self.symbol, self.candle = symbol, candle
        self.entries = {}                # "TEMPRANA" / "CIERRE" -> Entry


class Scanner:
    def __init__(self, client, mode=ALERT_MODE):
        self.client, self.mode = client, mode
        self.vols = {}                   # volumen en USDT de las últimas velas cerradas
        self.last_early, self.last_close = {}, {}   # cada señal tiene su propio cooldown
        self.pending = {}                # señales tempranas esperando el cierre de su vela

    def on_kline(self, k, event_ms=None, now=None):
        now = time.time() if now is None else now
        sym, candle, closed = k["s"], int(k["t"]), bool(k["x"])

        sig = self.pending.get(sym)
        if sig and sig.candle != candle:  # se perdió el mensaje de cierre (corte de conexión)
            del self.pending[sym]
            notify(f"SIN VERIFICAR {base_of(sym)}/{QUOTE}: no recibí el cierre de la vela. Mira el gráfico.", 0)

        hist = self.vols.get(sym)
        if hist is None:
            hist = self.vols[sym] = collections.deque(maxlen=WINDOW)
        o, price, qv = float(k["o"]), float(k["c"]), float(k["q"])

        if len(hist) == WINDOW:
            avg = sum(hist) / WINDOW
            buy = float(k.get("Q", 0)) / qv * 100 if qv > 0 else 0.0
            sec = min(60, max(0, int(((event_ms or now * 1000) - candle) / 1000)))
            # en modo "ambas", lo que solo cumple en el propio cierre lo trata _close
            if (
                self.mode != "cierre"
                and (not closed or self.mode == "temprana")
                and sym not in self.pending
                and now - self.last_early.get(sym, 0) > COOLDOWN
            ):
                m = medir(avg, o, price, qv, EARLY_VOL_RATIO, EARLY_MIN_MOVE)
                if m:
                    self._early(k, m, (m[0], m[1], buy, sec), price, event_ms, now)
            if closed and self.mode != "temprana":
                self._close(k, medir(avg, o, price, qv, VOL_RATIO, MIN_MOVE), (buy, 60), price, now)
        if closed:
            hist.append(qv)

    def _follow(self, sig):
        for h in FOLLOWUPS:
            spawn(follow_up(self.client, sig, h))

    def _text(self, sym, titulo, m, price):
        ratio, move, qv = m
        base = base_of(sym)
        return (
            f"{titulo}"
            f"Volumen: {ratio:.1f}x el promedio\n"
            f"Subida de la vela: {move * 100:.2f}%\n"
            f"Volumen en {QUOTE}: {qv:,.0f}\n"
            f"Precio: {price:.8g}\n"
            f"{bingx_line(base)}"
            f"https://www.binance.com/en/trade/{base}_{QUOTE}"
        )

    def _early(self, k, m, meta, price, event_ms, now):
        sym = k["s"]
        self.last_early[sym] = now
        sig = Signal(sym, int(k["t"]))
        titulo = (
            f"⚡ TEMPRANA {base_of(sym)}/{QUOTE} (1m)\n"
            f"Vela SIN cerrar (segundo {meta[3]}): puede deshacerse\n"
            f"Compras agresivas: {meta[2]:.0f}% del volumen\n"
        )
        sent = notify(self._text(sym, titulo, m, price), 0, event_ms or int(now * 1000), "la detección")
        sig.entries["TEMPRANA"] = Entry(sent, price, meta)
        if self.mode == "ambas":
            self.pending[sym] = sig
        self._follow(sig)

    def _close(self, k, m, extra, price, now):
        sym, base = k["s"], base_of(k["s"])
        sig = self.pending.pop(sym, None)
        fire = bool(m) and now - self.last_close.get(sym, 0) > COOLDOWN
        if fire:
            self.last_close[sym] = now
        meta = (m[0], m[1], *extra) if m else None
        closed_ms = int(k["T"]) + 1

        if sig:                              # hubo aviso temprano en esta vela
            if not m:
                o = float(k["o"])
                notify(
                    f"✖ NO CONFIRMADA {base}/{QUOTE}: la vela cerró sin cumplir "
                    f"({(price / o - 1) * 100:+.2f}% desde la apertura, precio {price:.8g}).",
                    0,
                )
                return
            sent = notify(
                self._text(sym, f"{base}/{QUOTE} (1m)\n✔ CONFIRMADA al cierre\n", m, price),
                0, closed_ms, "el cierre de la vela",
            )
            if fire:
                sig.entries["CIERRE"] = Entry(sent, price, meta)
        elif fire:                           # solo cumplió al cerrar
            sig = Signal(sym, int(k["t"]))
            sent = notify(
                self._text(sym, f"{base}/{QUOTE} (1m)\n", m, price), 0, closed_ms, "el cierre de la vela"
            )
            sig.entries["CIERRE"] = Entry(sent, price, meta)
            if self.mode == "ambas" and now - self.last_early.get(sym, 0) > COOLDOWN:
                # una señal temprana pura también habría entrado aquí
                self.last_early[sym] = now
                sig.entries["TEMPRANA"] = sig.entries["CIERRE"]
            self._follow(sig)


# ---------------------------------------------------------------- Seguimiento

async def klines(client, symbol, interval, start_ms, end_ms):
    """Velas REST entre start_ms y end_ms. None si no se pudo."""
    for attempt in range(3):
        for host in BINANCE_HOSTS:
            try:
                r = await client.get(
                    f"{host}/api/v3/klines",
                    params={"symbol": symbol, "interval": interval,
                            "startTime": start_ms, "endTime": end_ms, "limit": 1000},
                    timeout=15,
                )
                if r.status_code == 200:
                    return r.json()
            except (httpx.HTTPError, ValueError) as e:
                log.warning("klines %s falló en %s: %s", symbol, host, type(e).__name__)
        await asyncio.sleep(5 * (attempt + 1))
    return None


async def recorrido(client, symbol, t0, t1):
    """(entrada, salida, máximo, mínimo) entre los instantes t0 y t1 (ms). Precisión de 1 s en los extremos."""
    s0 = t0 // 1000 * 1000
    m_in = t0 // 60000 * 60000 + 60000       # primer minuto completo tras la entrada
    m_out = t1 // 60000 * 60000              # inicio del minuto de salida
    head = await klines(client, symbol, "1s", s0 - 300_000, m_in - 1)
    body = await klines(client, symbol, "1m", m_in, m_out - 1) if m_out > m_in else []
    tail = await klines(client, symbol, "1s", max(m_out, m_in), t1)
    if head is None or body is None or tail is None:
        return None
    antes = [c for c in head if c[0] <= s0]
    if not antes:
        return None
    entry = float(antes[-1][4])
    path = [c for c in head if c[0] > s0] + body + tail
    if not path:
        return None
    hi = max([entry] + [float(c[2]) for c in path])
    lo = min([entry] + [float(c[3]) for c in path])
    return entry, float(path[-1][4]), hi, lo


def tally(h):
    lineas = []
    for tipo in ("TEMPRANA", "CIERRE"):
        rs = STATS.get((tipo, h))
        if not rs:
            continue
        n = len(rs)
        partes = []
        for nombre, signo in (("long", 1), ("short", -1)):
            nets = [signo * r - COST for r in rs]
            partes.append(f"{nombre} gana {sum(x > 0 for x in nets) / n * 100:.0f}% media {sum(nets) / n * 100:+.2f}%")
        lineas.append(f"{tipo} (n={n}): " + " | ".join(partes))
    if not lineas:
        return ""
    if max(len(STATS.get((t, h), [])) for t in ("TEMPRANA", "CIERRE")) < 100:
        lineas.append("Con menos de 100 señales esto todavía es ruido.")
    return f"Acumulado {h}m desde el último reinicio (media = neta por operación):\n" + "\n".join(lineas)


async def follow_up(client, sig, h):
    """h minutos después de TU entrada: qué habría pasado con cada señal."""
    try:
        await asyncio.sleep(h * 60)          # mientras tanto se decide si la señal de cierre existe
        puntos = []
        for tipo in ("TEMPRANA", "CIERRE"):
            e = sig.entries.get(tipo)
            if not e:
                continue
            sent = await e.sent
            if sent is None:                 # el aviso no llegó: no habrías podido entrar
                continue
            puntos.append((tipo, e, int((sent + ENTRY_DELAY) * 1000)))
        if not puntos:
            return
        espera = max(t0 for _, _, t0 in puntos) / 1000 + h * 60 + 3 - time.time()
        if espera > 0:
            await asyncio.sleep(espera)

        nombre = f"{base_of(sig.symbol)}/{QUOTE}"
        bloques = []
        for tipo, e, t0 in puntos:
            res = await recorrido(client, sig.symbol, t0, t0 + h * 60_000)
            if not res:
                bloques.append(f"[{tipo}] no pude leer los precios de Binance.")
                continue
            entry, salida, hi, lo = res
            r = salida / entry - 1
            STATS[(tipo, h)].append(r)
            bloques.append(
                f"[{tipo}] {resumen_senal(e.meta)}\n"
                f"Entrada: {entry:.8g} -> Ahora: {salida:.8g} ({r * 100:+.2f}%)\n"
                f"Máximo: {(hi / entry - 1) * 100:+.2f}% | Mínimo: {(lo / entry - 1) * 100:+.2f}%\n"
                f"Neto: long {(r - COST) * 100:+.2f}% | short {(-r - COST) * 100:+.2f}%"
            )
        notify(
            f"SEGUIMIENTO {h}m - {nombre}\n"
            + "\n".join(bloques)
            + f"\n(entrada = aviso + {ENTRY_DELAY} s; neto tras {COST * 100:.2f}% de comisiones/slippage)\n\n"
            + tally(h)
        )
    except Exception as e:
        log.exception("Fallo en el seguimiento de %s a %dm: %s", sig.symbol, h, e)


# ---------------------------------------------------------------- Conexión con Binance

async def preload(client, symbol, vols, sem):
    """Carga por REST las últimas WINDOW velas cerradas: sin 20 min ciegos tras arrancar o reconectar."""
    vols.pop(symbol, None)        # si falla, se calienta en vivo (mejor que usar datos viejos)
    async with sem:
        for host in BINANCE_HOSTS:
            try:
                r = await client.get(
                    f"{host}/api/v3/klines",
                    params={"symbol": symbol, "interval": INTERVAL, "limit": WINDOW + 1},
                    timeout=15,
                )
                if r.status_code in (418, 429):   # límite de peticiones: no insistir
                    await asyncio.sleep(int(r.headers.get("Retry-After", 30)))
                    return
                if r.status_code != 200:
                    continue
                now_ms = time.time() * 1000
                cerradas = [float(c[7]) for c in r.json() if int(c[6]) < now_ms]
                vols[symbol] = collections.deque(cerradas[-WINDOW:], maxlen=WINDOW)
                return
            except (httpx.HTTPError, ValueError) as e:
                log.warning("Precarga de %s falló en %s: %s", symbol, host, type(e).__name__)


def on_message(raw, scanner):
    global LAG_WARNED
    data = json.loads(raw).get("data", {})
    k = data.get("k")
    if not k:
        return
    event_ms = data.get("E")
    if event_ms and time.time() * 1000 - event_ms > 5000 and time.time() - LAG_WARNED > 60:
        LAG_WARNED = time.time()
        log.warning("Voy con %.0f s de retraso respecto a Binance", time.time() - event_ms / 1000)
    scanner.on_kline(k, event_ms)


async def watch_group(group, client, scanner, sem):
    streams = "/".join(f"{s.lower()}@kline_{INTERVAL}" for s in group)
    backoff, host = 5, 0
    while True:
        try:
            await asyncio.gather(*(preload(client, s, scanner.vols, sem) for s in group))
            url = f"{BINANCE_WS_HOSTS[host % len(BINANCE_WS_HOSTS)]}/stream?streams={streams}"
            async with websockets.connect(url, ping_interval=20, max_size=2**22) as ws:
                log.info("Conectado a %d pares", len(group))
                backoff = 5
                while True:
                    on_message(await asyncio.wait_for(ws.recv(), SILENCE_TIMEOUT), scanner)
        except asyncio.TimeoutError:
            log.warning("%d s sin datos. Reconecto en %ds", SILENCE_TIMEOUT, backoff)
        except Exception as e:
            log.warning("Conexión caída (%s). Reintento en %ds", e, backoff)
        host += 1                  # prueba el otro servidor
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 120)


async def main():
    global SEND_QUEUE, BINGX_BASES
    if not TELEGRAM_TOKEN or not CHAT_ID:
        raise SystemExit("Faltan las variables TELEGRAM_TOKEN y/o TELEGRAM_CHAT_ID")
    if ALERT_MODE not in ("ambas", "temprana", "cierre"):
        raise SystemExit("ALERT_MODE debe ser ambas, temprana o cierre")
    SEND_QUEUE = asyncio.PriorityQueue()
    async with httpx.AsyncClient() as client:
        spawn(telegram_sender(client))
        symbols = await fetch_symbols(client)
        bingx_msg = ""
        if QUOTE == "USDT":
            BINGX_BASES = await fetch_bingx_bases(client)
            if BINGX_BASES is None:
                log.warning("Sin lista de BingX: escaneo todos los pares y sin enlace a BingX")
                bingx_msg = " (No pude leer la lista de BingX: escaneo todos los pares.)"
            elif ONLY_BINGX:
                total = len(symbols)
                fuera = [s for s in symbols if base_of(s) not in BINGX_BASES]
                symbols = [s for s in symbols if base_of(s) in BINGX_BASES]
                log.info("Sin perpetuo en BingX (excluidos): %s", ", ".join(fuera))
                bingx_msg = f" Solo pares con perpetuo USDT en BingX: {len(symbols)} de {total}."
        log.info("Escaneando %d pares %s, modo %s", len(symbols), QUOTE, ALERT_MODE)
        seg = " y ".join(f"{h}m" for h in FOLLOWUPS)
        notify(
            f"Bot iniciado: escaneando {len(symbols)} pares {QUOTE} en 1m, modo {ALERT_MODE}.{bingx_msg} "
            f"Seguimiento a {seg}."
        )
        groups = [symbols[i:i + STREAMS_PER_CONN] for i in range(0, len(symbols), STREAMS_PER_CONN)]
        scanner = Scanner(client)
        sem = asyncio.Semaphore(8)   # máximo de precargas REST a la vez
        await asyncio.gather(*(watch_group(g, client, scanner, sem) for g in groups))


if __name__ == "__main__":
    asyncio.run(main())
