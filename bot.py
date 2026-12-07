import json
import os
import threading
import time
from collections import defaultdict, deque

import requests
import websocket

TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

FAPI_REST = "https://fapi.binance.com"
FAPI_WS_STREAM = "wss://fstream.binance.com/stream"

TIMEFRAMES = ["1d", "4h", "1h", "15m", "5m", "1m"]
HISTORY_LIMIT = 120
MAX_SYMBOLS = 25
BTC_SYMBOL = "BTCUSDT"

PCT_THRESHOLDS = {
    "1d": 12.0,
    "4h": 7.0,
    "1h": 4.0,
    "15m": 2.2,
    "5m": 1.3,
    "1m": 0.8,
}

VOLUME_SPIKE_RATIO = 2.0
BTC_DUMP_FILTER_PCT = -1.5
SIGNAL_COOLDOWN_SEC = 180

candles = defaultdict(lambda: defaultdict(lambda: deque(maxlen=HISTORY_LIMIT)))
last_signal_ts = defaultdict(float)
lock = threading.Lock()


def send_telegram(text: str):
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        print("Не заданы TELEGRAM_TOKEN или TELEGRAM_CHAT_ID", flush=True)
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

    usdt_pairs = []
    for item in data:
        sym = item.get("symbol", "")
        if not sym.endswith("USDT"):
            continue
        if "_" in sym:
            continue
        quote_vol = float(item.get("quoteVolume", 0.0))
        usdt_pairs.append((sym, quote_vol))

    usdt_pairs.sort(key=lambda x: x[1], reverse=True)
    symbols = [s for s, _ in usdt_pairs[:limit]]
    if BTC_SYMBOL not in symbols:
        symbols.append(BTC_SYMBOL)
    return symbols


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
    print(f"Предзагрузка истории по {len(symbols)} парам...", flush=True)
    for idx, sym in enumerate(symbols, start=1):
        for tf in TIMEFRAMES:
            try:
                klines = fetch_klines(sym, tf, HISTORY_LIMIT)
                with lock:
                    candles[sym][tf].clear()
                    for k in klines:
                        candles[sym][tf].append(k)
            except Exception as e:
                print(f"Ошибка предзагрузки {sym} [{tf}]: {e}", flush=True)
            time.sleep(0.05)
        if idx % 5 == 0 or idx == len(symbols):
            print(f"Загружено пар: {idx}/{len(symbols)}", flush=True)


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
    threshold = PCT_THRESHOLDS[tf]
    vol_ratio = calc_volume_ratio(tf_list)

    direction = None
    if pct_move >= threshold and vol_ratio >= VOLUME_SPIKE_RATIO:
        direction = "PUMP"
    elif pct_move <= -threshold and vol_ratio >= VOLUME_SPIKE_RATIO:
        direction = "DUMP"

    if not direction:
        return None

    if direction == "PUMP" and symbol != BTC_SYMBOL:
        btc_dump, _ = is_btc_dumping()
        if btc_dump:
            return None

    return {
        "tf": tf,
        "direction": direction,
        "pct": pct_move,
        "vol_ratio": vol_ratio,
        "price": curr_price,
    }


def maybe_emit_signal(symbol: str):
    hits = []
    for tf in TIMEFRAMES:
        res = evaluate_symbol_tf(symbol, tf)
        if res:
            hits.append(res)

    if not hits:
        return

    pumps = [h for h in hits if h["direction"] == "PUMP"]
    dumps = [h for h in hits if h["direction"] == "DUMP"]

    if len(pumps) >= len(dumps) and pumps:
        sig_type = "PUMP"
        active_hits = pumps
    elif dumps:
        sig_type = "DUMP"
        active_hits = dumps
    else:
        return

    now = time.time()
    key = f"{symbol}:{sig_type}"
    with lock:
        if now - last_signal_ts[key] < SIGNAL_COOLDOWN_SEC:
            return
        last_signal_ts[key] = now

    _, btc_pct = is_btc_dumping()
    emoji = "🚀" if sig_type == "PUMP" else "🔻"
    lines = [
        f"{emoji} <b>{sig_type}</b> — <code>{symbol}</code>",
        f"Цена: <code>{active_hits[-1]['price']}</code> | BTC (15m): <code>{btc_pct:+.2f}%</code>",
        "Таймфреймы:",
    ]
    for h in active_hits:
        lines.append(
            f"• <b>{h['tf']}</b>: <code>{h['pct']:+.2f}%</code> (объём x<code>{h['vol_ratio']:.1f}</code>)"
        )

    send_telegram("\n".join(lines))


def on_ws_message(ws, message):
    try:
        msg = json.loads(message)
        data = msg.get("data", {})
        k = data.get("k")
        if not k:
            return

        symbol = k.get("s", "")
        tf = k.get("i", "")
        if tf not in TIMEFRAMES or not symbol:
            return

        candle = {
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
            dq = candles[symbol][tf]
            if dq and dq[-1]["open_time"] == candle["open_time"]:
                dq[-1] = candle
            else:
                dq.append(candle)

        maybe_emit_signal(symbol)
    except Exception as e:
        print(f"Ошибка обработки WS: {e}", flush=True)


def on_ws_error(ws, error):
    print(f"WS ошибка: {error}", flush=True)


def on_ws_close(ws, close_status_code, close_msg):
    print(f"WS закрыт: {close_status_code} {close_msg}", flush=True)


 v def run_futures_bot():
         print(f"[DEBUG v25] token_len={len(TELEGRAM_TOKEN)} chat_id={TELEGRAM_CHAT_ID!r}", flush=True)
         
    symbols = get_top_futures_symbols(MAX_SYMBOLS)
        preload_history(symbols)

    streams = []
    for sym in symbols:
        s_low = sym.lower()
        for tf in TIMEFRAMES:
            streams.append(f"{s_low}@kline_{tf}")

    send_telegram(
        f"✅ Binance Futures бот запущен.\n"
        f"Пар: <code>{len(symbols)}</code>, ТФ: <code>{', '.join(TIMEFRAMES)}</code>,\n"
        f"фильтр BTC активен."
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
            ws.run_forever(ping_interval=20, ping_timeout=10)
        except Exception as e:
            print(f"Ошибка цикла WebSocket: {e}", flush=True)
        time.sleep(5)


if __name__ == "__main__":
    run_futures_bot()
