import json
import os
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

# ==============================================================================
# CONFIGURACIÓN DE ESTRATEGIA Y PORTAFOLIO (DRY-RUN MULTI-PAR)
# ==============================================================================
DRY_RUN = True
CAPITAL_INICIAL = float(os.getenv("CAPITAL_INICIAL", "30.0"))
RIESGO_FIJO_USDT = float(os.getenv("RIESGO_FIJO_USDT", "1.0"))
MAX_POSICIONES_SIMULTANEAS = int(os.getenv("MAX_POSICIONES_SIMULTANEAS", "2"))
COMISION = 0.0006
PERMITIR_REDONDEO_MIN_QTY = False

HORAS_SOLAP_EUNY = {13, 14, 15, 16}  # 13:00 a 16:59 UTC (cierre de vela 1H)
PERIODO_DONCHIAN = 20
PERIODO_ADX = 14
UMBRAL_ADX = 25.0
PERIODO_ATR = 14
PERIODO_EMA = 200
LOOKBACK_PENDIENTE_EMA = 24
MIN_PENDIENTE_EMA_PCT = 0.50

PCT_TP_PARCIAL = 0.50
TP_R = 1.5
BE_TRAS_TP = True
MULT_SL_ATR = 1.5
MULT_TRAILING_ATR = 2.5

PARES_ACTIVOS = [
    {"symbol": "SOLUSDT",  "min_qty": 0.1, "step": 0.1},
    {"symbol": "AVAXUSDT", "min_qty": 0.1, "step": 0.1},
    {"symbol": "ARBUSDT",  "min_qty": 1.0, "step": 1.0},
]

# Endpoints públicos de velas 1H (Bitunix Futures -> respaldo Binance Futures/Spot)
ENDPOINTS_KLINES = [
    "https://fapi.bitunix.com/api/v1/futures/market/kline",
    "https://fapi.binance.com/fapi/v1/klines",
    "https://data-api.binance.vision/api/v3/klines",
]

# Telegram opcional por variables de entorno en Render
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

STATE_FILE = os.getenv("STATE_FILE", "bot_state_dryrun.json")
CHECK_INTERVAL_SEC = int(os.getenv("CHECK_INTERVAL_SEC", "60"))

STATE_LOCK = threading.Lock()
ESTADO_RUNTIME = {
    "status": "starting",
    "dry_run": DRY_RUN,
    "capital": CAPITAL_INICIAL,
    "pico_capital": CAPITAL_INICIAL,
    "max_dd_pct": 0.0,
    "posiciones": {},
    "ultima_vela_procesada": {},
    "trades_cerrados": [],
    "ultimo_ciclo_utc": None,
    "ultimo_error": None,
}


def log(msg):
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"[{ts}] {msg}", flush=True)


def enviar_telegram(texto):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
        payload = urllib.parse.urlencode({"chat_id": TELEGRAM_CHAT_ID, "text": texto}).encode("utf-8")
        req = urllib.request.Request(url, data=payload, method="POST")
        with urllib.request.urlopen(req, timeout=10):
            pass
    except Exception as e:
        log(f"[TELEGRAM WARN] No se pudo enviar alerta: {e}")


def guardar_estado():
    with STATE_LOCK:
        try:
            with open(STATE_FILE, "w", encoding="utf-8") as f:
                json.dump(ESTADO_RUNTIME, f, indent=2)
        except Exception as e:
            log(f"[STATE WARN] Error guardando estado: {e}")


def cargar_estado():
    if not os.path.exists(STATE_FILE):
        return
    with STATE_LOCK:
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                saved = json.load(f)
            ESTADO_RUNTIME.update(saved)
            log(f"Estado previo restaurado | Capital: ${ESTADO_RUNTIME['capital']:.2f} | Posiciones: {list(ESTADO_RUNTIME['posiciones'].keys())}")
        except Exception as e:
            log(f"[STATE WARN] No se pudo restaurar estado previo: {e}")


def http_get_json(url, timeout=15):
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "Mozilla/5.0 (RenderBot/1.0)", "Accept": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def normalizar_velas(raw_data):
    velas_map = {}
    if isinstance(raw_data, dict):
        for k in ("data", "candles", "list", "klines"):
            if k in raw_data and isinstance(raw_data[k], list):
                raw_data = raw_data[k]
                break
    if not isinstance(raw_data, list):
        return []

    for item in raw_data:
        if isinstance(item, dict):
            ts = item.get("ts") or item.get("time") or item.get("timestamp") or item.get("openTime") or 0
            o = float(item.get("open") or item.get("o"))
            h = float(item.get("high") or item.get("h"))
            l = float(item.get("low") or item.get("l"))
            c = float(item.get("close") or item.get("c"))
        elif isinstance(item, (list, tuple)) and len(item) >= 5:
            ts = int(item[0])
            o, h, l, c = float(item[1]), float(item[2]), float(item[3]), float(item[4])
        else:
            continue

        ts = int(ts)
        if ts > 1e12:
            ts //= 1000
        velas_map[ts] = {"ts": ts, "o": o, "h": h, "l": l, "c": c}

    return [velas_map[k] for k in sorted(velas_map.keys())]


def obtener_velas_cerradas_1h(symbol, limite=300):
    now_ts = int(time.time())
    inicio_vela_actual = (now_ts // 3600) * 3600

    for base_url in ENDPOINTS_KLINES:
        intervalo = "60m" if "bitunix.com" in base_url else "1h"
        params = urllib.parse.urlencode({
            "symbol": symbol,
            "interval": intervalo,
            "limit": limite,
        })
        try:
            raw = http_get_json(f"{base_url}?{params}")
            velas = normalizar_velas(raw)
            cerradas = [v for v in velas if v["ts"] < inicio_vela_actual]
            if len(cerradas) >= 250:
                return cerradas
        except Exception:
            continue
    return []


def calcular_ema(valores, periodo):
    n = len(valores)
    ema = [0.0] * n
    if n < periodo:
        return ema
    ema[periodo - 1] = sum(valores[:periodo]) / periodo
    k = 2.0 / (periodo + 1)
    for i in range(periodo, n):
        ema[i] = (valores[i] - ema[i - 1]) * k + ema[i - 1]
    return ema


def calcular_atr_y_adx(velas, p_atr, p_adx):
    n = len(velas)
    tr = [0.0] * n
    plus_dm = [0.0] * n
    minus_dm = [0.0] * n

    for i in range(1, n):
        h, l, pc = velas[i]["h"], velas[i]["l"], velas[i - 1]["c"]
        ph, pl = velas[i - 1]["h"], velas[i - 1]["l"]
        tr[i] = max(h - l, abs(h - pc), abs(l - pc))
        up = h - ph
        down = pl - l
        plus_dm[i] = up if (up > down and up > 0) else 0.0
        minus_dm[i] = down if (down > up and down > 0) else 0.0

    atr = [0.0] * n
    adx = [0.0] * n
    dx_list = [0.0] * n

    if n > p_atr:
        tr_s = sum(tr[1 : p_atr + 1])
        pdm_s = sum(plus_dm[1 : p_adx + 1])
        mdm_s = sum(minus_dm[1 : p_adx + 1])

        for i in range(p_atr, n):
            if i > p_atr:
                tr_s = tr_s - (tr_s / p_atr) + tr[i]
                pdm_s = pdm_s - (pdm_s / p_adx) + plus_dm[i]
                mdm_s = mdm_s - (mdm_s / p_adx) + minus_dm[i]
            atr[i] = tr_s / p_atr
            if tr_s > 0:
                pdi = 100.0 * (pdm_s / tr_s)
                mdi = 100.0 * (mdm_s / tr_s)
                denom = pdi + mdi
                dx_list[i] = 100.0 * abs(pdi - mdi) / denom if denom > 0 else 0.0

        inicio_adx = p_adx * 2
        if inicio_adx < n:
            adx_val = sum(dx_list[p_adx:inicio_adx]) / p_adx
            adx[inicio_adx - 1] = adx_val
            for i in range(inicio_adx, n):
                adx_val = ((adx_val * (p_adx - 1)) + dx_list[i]) / p_adx
                adx[i] = adx_val

    return atr, adx


def ajustar_cantidad(capital_disponible, dist_sl, min_qty, qty_step):
    if dist_sl <= 0 or capital_disponible <= 0:
        return 0.0
    riesgo_usd = min(RIESGO_FIJO_USDT, capital_disponible)
    qty_teorica = riesgo_usd / dist_sl
    if qty_teorica < min_qty:
        return min_qty if PERMITIR_REDONDEO_MIN_QTY else 0.0
    pasos = int(qty_teorica / qty_step)
    qty_ajustada = round(pasos * qty_step, 6)
    return max(qty_ajustada, min_qty) if PERMITIR_REDONDEO_MIN_QTY else qty_ajustada


def cerrar_parte(lado, entrada, precio_salida, qty_cerrar):
    if qty_cerrar <= 0:
        return 0.0
    bruto = (precio_salida - entrada) * qty_cerrar if lado == "LONG" else (entrada - precio_salida) * qty_cerrar
    comision = (entrada + precio_salida) * qty_cerrar * COMISION
    return bruto - comision


def actualizar_drawdown():
    cap = ESTADO_RUNTIME["capital"]
    if cap > ESTADO_RUNTIME["pico_capital"]:
        ESTADO_RUNTIME["pico_capital"] = cap
    pico = ESTADO_RUNTIME["pico_capital"]
    dd = ((pico - cap) / pico * 100.0) if pico > 0 else 0.0
    if dd > ESTADO_RUNTIME["max_dd_pct"]:
        ESTADO_RUNTIME["max_dd_pct"] = round(dd, 4)


def procesar_par(par_cfg):
    sym = par_cfg["symbol"]
    velas = obtener_velas_cerradas_1h(sym, limite=300)
    if len(velas) < 250:
        log(f"[{sym}] Velas insuficientes ({len(velas)}).")
        return

    ultima_v = velas[-1]
    ts_vela = ultima_v["ts"]
    if ESTADO_RUNTIME["ultima_vela_procesada"].get(sym) == ts_vela:
        return

    closes = [v["c"] for v in velas]
    ema_arr = calcular_ema(closes, PERIODO_EMA)
    atr_arr, adx_arr = calcular_atr_y_adx(velas, PERIODO_ATR, PERIODO_ADX)

    idx = len(velas) - 1
    v = velas[idx]
    ema_now = ema_arr[idx]
    ema_prev = ema_arr[idx - LOOKBACK_PENDIENTE_EMA]
    atr_val = atr_arr[idx]
    adx_val = adx_arr[idx]
    hora_utc = datetime.fromtimestamp(v["ts"], tz=timezone.utc).hour
    vela_str = datetime.fromtimestamp(v["ts"], tz=timezone.utc).strftime("%Y-%m-%d %H:00 UTC")

    with STATE_LOCK:
        pos = ESTADO_RUNTIME["posiciones"].get(sym)

        if pos is not None:
            lado = pos["lado"]
            entrada = pos["entrada"]
            qty_rest = pos["qty_rest"]

            if not pos["tp_hecho"] and qty_rest > 0:
                tp_ok = (v["h"] >= pos["tp_precio"]) if lado == "LONG" else (v["l"] <= pos["tp_precio"])
                if tp_ok:
                    qty_tp = round(qty_rest * PCT_TP_PARCIAL, 6)
                    pnl_tp = cerrar_parte(lado, entrada, pos["tp_precio"], qty_tp)
                    ESTADO_RUNTIME["capital"] = round(ESTADO_RUNTIME["capital"] + pnl_tp, 4)
                    pos["qty_rest"] = round(qty_rest - qty_tp, 6)
                    pos["tp_hecho"] = True

                    if BE_TRAS_TP:
                        if lado == "LONG" and entrada > pos["sl"]:
                            pos["sl"] = entrada
                        elif lado == "SHORT" and entrada < pos["sl"]:
                            pos["sl"] = entrada

                    actualizar_drawdown()
                    ESTADO_RUNTIME["trades_cerrados"].append({
                        "ts": vela_str, "symbol": sym, "tipo": "TP_PARCIAL",
                        "lado": lado, "precio": pos["tp_precio"], "pnl": round(pnl_tp, 4),
                    })
                    msg = f"[DRY-RUN TP 50%] {sym} {lado} @ {pos['tp_precio']:.4f} | PnL: {pnl_tp:+.2f}$ | Cap: ${ESTADO_RUNTIME['capital']:.2f}"
                    log(msg)
                    enviar_telegram(msg)

            if pos is not None and pos["qty_rest"] > 0:
                cerrada = False
                precio_salida = 0.0

                if lado == "LONG":
                    nuevo_sl = v["h"] - MULT_TRAILING_ATR * atr_val
                    if nuevo_sl > pos["sl"]:
                        pos["sl"] = round(nuevo_sl, 6)
                    if v["l"] <= pos["sl"]:
                        precio_salida = pos["sl"]
                        cerrada = True
                else:
                    nuevo_sl = v["l"] + MULT_TRAILING_ATR * atr_val
                    if nuevo_sl < pos["sl"]:
                        pos["sl"] = round(nuevo_sl, 6)
                    if v["h"] >= pos["sl"]:
                        precio_salida = pos["sl"]
                        cerrada = True

                if cerrada:
                    pnl_rem = cerrar_parte(lado, entrada, precio_salida, pos["qty_rest"])
                    ESTADO_RUNTIME["capital"] = round(ESTADO_RUNTIME["capital"] + pnl_rem, 4)
                    actualizar_drawdown()
                    ESTADO_RUNTIME["trades_cerrados"].append({
                        "ts": vela_str, "symbol": sym, "tipo": "CIERRE_SL_TRAIL",
                        "lado": lado, "precio": precio_salida, "pnl": round(pnl_rem, 4),
                    })
                    del ESTADO_RUNTIME["posiciones"][sym]
                    msg = f"[DRY-RUN CIERRE] {sym} {lado} @ {precio_salida:.4f} | PnL: {pnl_rem:+.2f}$ | Cap: ${ESTADO_RUNTIME['capital']:.2f}"
                    log(msg)
                    enviar_telegram(msg)

        elif hora_utc in HORAS_SOLAP_EUNY:
            pendiente_pct = abs(ema_now - ema_prev) / ema_prev * 100.0 if ema_prev > 0 else 0.0
            if atr_val > 0 and ema_now > 0 and adx_val >= UMBRAL_ADX and pendiente_pct >= MIN_PENDIENTE_EMA_PCT:
                ventana = velas[idx - PERIODO_DONCHIAN : idx]
                d_high = max(x["h"] for x in ventana)
                d_low = min(x["l"] for x in ventana)
                dist_sl = MULT_SL_ATR * atr_val

                lado_senal = None
                if v["c"] > d_high and v["c"] > ema_now and ema_now >= ema_prev:
                    lado_senal = "LONG"
                elif v["c"] < d_low and v["c"] < ema_now and ema_now <= ema_prev:
                    lado_senal = "SHORT"

                if lado_senal is not None:
                    abiertas = len(ESTADO_RUNTIME["posiciones"])
                    if abiertas >= MAX_POSICIONES_SIMULTANEAS:
                        log(f"[{sym}] Señal {lado_senal} omitida por cupo ({abiertas}/{MAX_POSICIONES_SIMULTANEAS} activas).")
                    else:
                        qty_total = ajustar_cantidad(ESTADO_RUNTIME["capital"], dist_sl, par_cfg["min_qty"], par_cfg["step"])
                        if qty_total > 0:
                            sl_ini = round((v["c"] - dist_sl) if lado_senal == "LONG" else (v["c"] + dist_sl), 6)
                            tp_ini = round((v["c"] + TP_R * dist_sl) if lado_senal == "LONG" else (v["c"] - TP_R * dist_sl), 6)
                            ESTADO_RUNTIME["posiciones"][sym] = {
                                "lado": lado_senal,
                                "entrada": v["c"],
                                "qty_total": qty_total,
                                "qty_rest": qty_total,
                                "sl": sl_ini,
                                "tp_precio": tp_ini,
                                "tp_hecho": False,
                                "abierta_utc": vela_str,
                            }
                            msg = (
                                f"[DRY-RUN ENTRADA] {sym} {lado_senal} @ {v['c']:.4f} | Qty: {qty_total} | "
                                f"SL: {sl_ini:.4f} | TP1: {tp_ini:.4f} | ADX: {adx_val:.1f}"
                            )
                            log(msg)
                            enviar_telegram(msg)
                        else:
                            log(f"[{sym}] Señal {lado_senal} omitida por min_qty.")

        ESTADO_RUNTIME["ultima_vela_procesada"][sym] = ts_vela


def loop_trading():
    log(f"Iniciando motor DRY-RUN | Pares: {[p['symbol'] for p in PARES_ACTIVOS]} | MaxPos: {MAX_POSICIONES_SIMULTANEAS}")
    enviar_telegram(f"Bot DRY-RUN iniciado en Render (SOL/AVAX/ARB | Max {MAX_POSICIONES_SIMULTANEAS} pos | Cap ${CAPITAL_INICIAL:.2f})")

    while True:
        try:
            for par_cfg in PARES_ACTIVOS:
                procesar_par(par_cfg)
            with STATE_LOCK:
                ESTADO_RUNTIME["status"] = "running"
                ESTADO_RUNTIME["ultimo_ciclo_utc"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
                ESTADO_RUNTIME["ultimo_error"] = None
            guardar_estado()
        except Exception as e:
            with STATE_LOCK:
                ESTADO_RUNTIME["status"] = "error"
                ESTADO_RUNTIME["ultimo_error"] = str(e)
            log(f"[ERROR CICLO] {e}")
        time.sleep(CHECK_INTERVAL_SEC)


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path in ("/", "/health", "/status"):
            with STATE_LOCK:
                payload = json.dumps(ESTADO_RUNTIME, indent=2).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, format, *args):
        return


def main():
    cargar_estado()
    hilo_bot = threading.Thread(target=loop_trading, daemon=True)
    hilo_bot.start()

    port = int(os.getenv("PORT", "10000"))
    server = HTTPServer(("0.0.0.0", port), HealthHandler)
    log(f"Servidor HTTP activo en puerto {port} (listo para UptimeRobot en /health)")
    server.serve_forever()


if __name__ == "__main__":
    main()
