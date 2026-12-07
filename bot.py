import os
import json
import time
import threading
from collections import defaultdict, deque
import requests
import websocket

# ==============================================================================
# НАСТРОЙКИ И ПЕРЕМЕННЫЕ ОКРУЖЕНИЯ
# ==============================================================================
TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")

FAPI_REST = os.getenv("FAPI_REST", "https://fapi.binance.com")
FAPI_WS_STREAM = os.getenv("FAPI_WS_STREAM", "wss://fstream.binance.com/stream")

MAX_SYMBOLS = int(os.getenv("MAX_SYMBOLS", "25"))
HISTORY_LIMIT = int(os.getenv("HISTORY_LIMIT", "100"))
BTC_SYMBOL = os.getenv("BTC_SYMBOL", "BTCUSDT")
BTC_DUMP_FILTER_PCT = float(os.getenv("BTC_DUMP_FILTER_PCT", "-1.5"))
VOL_RATIO_MIN = float(os.getenv("VOL_RATIO_MIN", "1.5"))

TIMEFRAMES = ["1d", "4h", "1h", "15m", "5m", "1m"]

PCT_THRESHOLDS = {
    "1d": 8.0,
    "4h": 5.0,
    "1h": 3.0,
    "15m": 1.8,
    "5m": 1.2,
    "1m": 0.8,
}

TF_TO_MS = {
    "1m": 60_000,
    "5m": 300_000,
    "15m": 900_000,
    "1h": 3_600_000,
    "4h": 14_400_000,
    "1d": 86_400_000,
}

lock = threading.Lock()
candles = defaultdict(lambda: defaultdict(lambda: deque(maxlen=HISTORY_LIMIT)))
last_alert_ts = {}


# ==============================================================================
# TELEGRAM И ОТБОР ВОЛАТИЛЬНЫХ АЛЬТКОИНОВ
# ==============================================================================
def send_telegram(text: str):
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        print("Telegram не настроен: отсутствует TELEGRAM_TOKEN или TELEGRAM_CHAT_ID", flush=True)
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    try:
        r = requests.post(url, json=payload, timeout=10)
        if not r.ok:
            print(f"Ошибка Telegram API ({r.status_code}): {r.text}", flush=True)
    except Exception as e:
        print(f"Ошибка отправки в Telegram: {e}", flush=True)


def get_top_futures_symbols(limit: int = MAX_SYMBOLS):
    url = f"{FAPI_REST}/fapi/v1/ticker/24hr"
    r = requests.get(url, timeout=10)
    r.raise_for_status()
    data = r.json()

    excluded = {
        BTC_SYMBOL,
        "ETHUSDT",
        "BNBUSDT",
        "USDCUSDT",
        "FDUSDUSDT",
        "DAIUSDT",
        "TUSDUSDT",
        "USDPUSDT",
    }
    min_quote_volume = 5_000_000.0
    pool_size = max(limit * 4, 80)

    candidates = []
    for item in data:
        sym = item.get("symbol", "")
        if not sym.endswith("USDT") or "_" in sym or sym in excluded:
            continue

        try:
            quote_vol = float(item.get("quoteVolume", 0.0))
            high_p = float(item.get("highPrice", 0.0))
            low_p = float(item.get("lowPrice", 0.0))
        except (TypeError, ValueError):
            continue

        if quote_vol < min_quote_volume or low_p <= 0 or high_p < low_p:
            continue

        vol_range_pct = ((high_p - low_p) / low_p) * 100.0
        candidates.append((sym, vol_range_pct, quote_vol))

    candidates.sort(key=lambda x: x[1], reverse=True)
    top_alts = [s for s, _, _ in candidates[:pool_size]][:limit]
    return top_alts


# ==============================================================================
# ИСТОРИЯ И АНАЛИТИКА
# ==============================================================================
def fetch_klines(symbol: str, interval: str, limit: int = HISTORY_LIMIT):
    url = f"{FAPI_REST}/fapi/v1/klines"
    params = {"symbol": symbol, "interval": interval, "limit": limit}
    r = requests.get(url, params=params, timeout=10)
    r.raise_for_status()
    rows = r.json()
    parsed = []
    for row in rows:
        parsed.append({
            "open_time": int(row[0]),
            "open": float(row[1]),
            "high": float(row[2]),
            "low": float(row[3]),
            "close": float(row[4]),
            "volume": float(row[5]),
            "close_time": int(row[6]),
            "is_closed": True,
        })
    return parsed


def preload_history(symbols):
    all_syms = list(dict.fromkeys(list(symbols) + [BTC_SYMBOL]))
    print(f"Предзагрузка истории по {len(symbols)} парам (+ {BTC_SYMBOL} для фильтра)...", flush=True)
    for idx, sym in enumerate(all_syms, start=1):
        for tf in TIMEFRAMES:
            try:
                klines = fetch_klines(sym, tf, HISTORY_LIMIT)
                with lock:
                    candles[sym][tf].clear()
                    for k in klines:
                        candles[sym][tf].append(k)
            except Exception as e:
                print(f"Ошибка предзагрузки {sym} {tf}: {e}", flush=True)
            time.sleep(0.05)
        if idx % 5 == 0 or idx == len(all_syms):
            print(f"Загружено пар: {idx}/{len(all_syms)}", flush=True)


def is_btc_dumping():
    with lock:
        btc_15m = list(candles[BTC_SYMBOL]["15m"])
    if len(btc_15m) < 2:
        return False, 0.0
    prev_close = btc_15m[-2]["close"]
    curr_close = btc_15m[-1]["close"]
    if prev_close <= 0:
        return False, 0.0
    pct_change = ((curr_close - prev_close) / prev_close) * 100.0
    return pct_change <= BTC_DUMP_FILTER_PCT, pct_change


def calc_volume_ratio(tf_candles):
    if len(tf_candles) < 6:
        return 1.0
    hist_vols = [c["volume"] for c in tf_candles[-21:-1]]
    if not hist_vols:
        return 1.0
    avg_vol = sum(hist_vols) / len(hist_vols)
    if avg_vol <= 0:
        return 1.0
    curr_vol = tf_candles[-1]["volume"]
    return curr_vol / avg_vol


def evaluate_symbol_tf(symbol: str, tf: str):
    with lock:
        tf_list = list(candles[symbol][tf])
    if len(tf_list) < 2:
        return None

    open_price = tf_list[-1]["open"]
    curr_price = tf_list[-1]["close"]
    if open_price <= 0:
        return None

    pct_move = ((curr_price - open_price) / open_price) * 100.0
    threshold = PCT_THRESHOLDS.get(tf, 2.0)
    vol_ratio = calc_volume_ratio(tf_list)

    direction = None
    if pct_move >= threshold and vol_ratio >= VOL_RATIO_MIN:
        direction = "PUMP"
    elif pct_move <= -threshold and vol_ratio >= VOL_RATIO_MIN:
        direction = "DUMP"

    if not direction:
        return None

    return {
        "symbol": symbol,
        "tf": tf,
        "direction": direction,
        "pct_move": pct_move,
        "vol_ratio": vol_ratio,
        "price": curr_price,
    }


# ==============================================================================
# WEBSOCKET ОБРАБОТЧИКИ
# ==============================================================================
def on_ws_message(ws, message):
    try:
        payload = json.loads(message)
        data = payload.get("data", payload)
        k = data.get("k")
        if not k:
            return

        sym = k.get("s", "")
        tf = k.get("i", "")
        if not sym or tf not in TIMEFRAMES:
            return

        candle_obj = {
            "open_time": int(k["t"]),
            "open": float(k["o"]),
            "high": float(k["h"]),
            "low": float(k["l"]),
            "close": float(k["c"]),
            "volume": float(k["v"]),
            "close_time": int(k["T"]),
            "is_closed": bool(k["x"]),
        }

        with lock:
            dq = candles[sym][tf]
            if dq and dq[-1]["open_time"] == candle_obj["open_time"]:
                dq[-1] = candle_obj
            else:
                dq.append(candle_obj)

        active_symbols = getattr(ws, "active_symbols", set())
        if sym not in active_symbols:
            return

        signal = evaluate_symbol_tf(sym, tf)
        if not signal:
            return

        btc_dump, btc_pct = is_btc_dumping()
        if signal["direction"] == "PUMP" and btc_dump:
            return

        cooldown_sec = max(TF_TO_MS.get(tf, 60_000) // 1000, 60)
        key = (sym, tf, signal["direction"])
        now_ts = time.time()

        with lock:
            prev_ts = last_alert_ts.get(key, 0.0)
            if now_ts - prev_ts < cooldown_sec:
                return
            last_alert_ts[key] = now_ts

        emoji = "🚀" if signal["direction"] == "PUMP" else "🔻"
        msg = (
            f"{emoji} <b>{signal['direction']}</b> | <code>{signal['symbol']}</code> (<code>{signal['tf']}</code>)\n"
            f"Цена: <code>{signal['price']}</code>\n"
            f"Движение: <code>{signal['pct_move']:+.2f}%</code> | Объём: <code>{signal['vol_ratio']:.1f}x</code>\n"
            f"BTC 15m: <code>{btc_pct:+.2f}%</code>"
        )
        send_telegram(msg)
    except Exception as e:
        print(f"Ошибка обработки WS сообщения: {e}", flush=True)


def on_ws_error(ws, error):
    print(f"WS ошибка: {error}", flush=True)


def on_ws_close(ws, close_status_code, close_msg):
    print(f"WS закрыт: {close_status_code} {close_msg}", flush=True)


# ==============================================================================
# ЗАПУСК БОТА
# ==============================================================================
def run_futures_bot():
    print(f"[DEBUG v25] token_len={len(TELEGRAM_TOKEN)} chat_id={TELEGRAM_CHAT_ID}", flush=True)

    symbols = get_top_futures_symbols(MAX_SYMBOLS)
    print(f"Отобрано волатильных альткоинов ({len(symbols)}): {', '.join(symbols)}", flush=True)
    preload_history(symbols)

    stream_syms = list(dict.fromkeys(list(symbols) + [BTC_SYMBOL]))
    streams = []
    for sym in stream_syms:
        s_low = sym.lower()
        for tf in TIMEFRAMES:
            streams.append(f"{s_low}@kline_{tf}")

    send_telegram(
        f"✅ Binance Futures бот запущен.\n"
        f"Альткоинов: <code>{len(symbols)}</code>, ТФ: 1d, 4h, 1h, 15m, 5m, 1m, фильтр BTC активен.\n"
        f"Пары: <code>{', '.join(symbols)}</code>"
    )
    print("Бот запущен, подключаемся к WebSocket...", flush=True)

    while True:
        try:
            url = f"{FAPI_WS_STREAM}?streams={'/'.join(streams)}"
            ws = websocket.WebSocketApp(
                url,
                on_message=on_ws_message,
                on_error=on_ws_error,
                on_close=on_ws_close,
            )
            ws.active_symbols = set(symbols)
            ws.run_forever(ping_interval=20, ping_timeout=10)
        except Exception as e:
            print(f"Ошибка цикла WebSocket: {e}", flush=True)
        time.sleep(5)


if __name__ == "__main__":
    run_futures_bot()
