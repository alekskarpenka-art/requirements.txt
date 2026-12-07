import json
import os
import threading
import time
from collections import defaultdict, deque
import requests
import websocket

TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN", "ВАШ_TELEGRAM_BOT_TOKEN")
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "ВАШ_CHAT_ID")

FUTURES_TICKER_URL = "https://fapi.binance.com/fapi/v1/ticker/24hr"
FUTURES_KLINES_URL = "https://fapi.binance.com/fapi/v1/klines"
FUTURES_WS_BASE = "wss://fstream.binance.com/stream?streams="

BTC_SYMBOL = "BTCUSDT"
TIMEFRAMES = ["1d", "4h", "1h", "15m", "5m", "1m"]
MIN_QUOTE_VOLUME_24H = 10_000_000
MAX_SYMBOLS = 60
AGGREGATION_WINDOW_SEC = 25
ALERT_COOLDOWN_SEC = 900

TF_CONFIG: dict[str, dict[str, float | int]] = {
    "1d":  {"pump_pct": 15.0, "dump_pct": 12.0, "vol_ratio": 2.5, "lookback": 14, "btc_max_drop_pct": 4.0, "btc_dump_trigger_pct": 5.0},
    "4h":  {"pump_pct": 10.0, "dump_pct": 8.0,  "vol_ratio": 2.5, "lookback": 14, "btc_max_drop_pct": 2.5, "btc_dump_trigger_pct": 3.5},
    "1h":  {"pump_pct": 7.0,  "dump_pct": 6.0,  "vol_ratio": 3.0, "lookback": 14, "btc_max_drop_pct": 1.5, "btc_dump_trigger_pct": 2.5},
    "15m": {"pump_pct": 5.0,  "dump_pct": 4.5,  "vol_ratio": 3.0, "lookback": 14, "btc_max_drop_pct": 1.0, "btc_dump_trigger_pct": 1.5},
    "5m":  {"pump_pct": 3.5,  "dump_pct": 3.0,  "vol_ratio": 3.5, "lookback": 14, "btc_max_drop_pct": 0.7, "btc_dump_trigger_pct": 1.0},
    "1m":  {"pump_pct": 2.0,  "dump_pct": 2.0,  "vol_ratio": 4.0, "lookback": 14, "btc_max_drop_pct": 0.5, "btc_dump_trigger_pct": 0.8},
}


def send_telegram(text: str) -> None:
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    payload = {"chat_id": CHAT_ID, "text": text, "parse_mode": "HTML"}
    try:
        requests.post(url, json=payload, timeout=10)
    except requests.RequestException as exc:
        print(f"Ошибка отправки в Telegram: {exc}")


def get_top_futures_symbols(limit: int = MAX_SYMBOLS) -> list[str]:
    resp = requests.get(FUTURES_TICKER_URL, timeout=15)
    resp.raise_for_status()
    tickers = resp.json()
    filtered = [
        t for t in tickers
        if t.get("symbol", "").endswith("USDT")
        and "_" not in t["symbol"]
        and float(t.get("quoteVolume", 0.0)) >= MIN_QUOTE_VOLUME_24H
    ]
    filtered.sort(key=lambda x: float(x["quoteVolume"]), reverse=True)
    symbols = [item["symbol"] for item in filtered[:limit]]
    if BTC_SYMBOL not in symbols:
        symbols.insert(0, BTC_SYMBOL)
    return symbols


class FuturesPumpDumpEngine:
    def __init__(self, symbols: list[str], timeframes: list[str]) -> None:
        self.symbols = symbols
        self.timeframes = timeframes
        self.candles: dict[tuple[str, str], deque[dict]] = {
            (s, tf): deque(maxlen=20)
            for s in symbols
            for tf in timeframes
        }
        self.btc_change_pct: dict[str, float] = {tf: 0.0 for tf in timeframes}
        self.pending: dict[tuple[str, str], dict[str, dict]] = defaultdict(dict)
        self.pending_first_seen: dict[tuple[str, str], float] = {}
        self.last_sent_ts: dict[tuple[str, str], float] = {}
        self.lock = threading.Lock()

    def preload_history(self) -> None:
        for symbol in self.symbols:
            for tf in self.timeframes:
                lookback = int(TF_CONFIG[tf]["lookback"])
                try:
                    resp = requests.get(
                        FUTURES_KLINES_URL,
                        params={"symbol": symbol, "interval": tf, "limit": lookback + 2},
                        timeout=10,
                    )
                    resp.raise_for_status()
                    raw = resp.json()
                    for row in raw[:-1][-lookback:]:
                        self.candles[(symbol, tf)].append({
                            "high": float(row[2]),
                            "low": float(row[3]),
                            "vol": float(row[5]),
                        })
                    if len(raw) >= 1 and symbol == BTC_SYMBOL:
                        last_open = float(raw[-1][1])
                        last_close = float(raw[-1][4])
                        if last_open > 0:
                            self.btc_change_pct[tf] = ((last_close - last_open) / last_open) * 100.0
                    time.sleep(0.04)
                except Exception as exc:
                    print(f"Ошибка предзагрузки {symbol} {tf}: {exc}")

    def _is_btc_dumping(self, tf: str) -> tuple[bool, float]:
        cfg = TF_CONFIG[tf]
        btc_chg = self.btc_change_pct.get(tf, 0.0)
        tf_idx = self.timeframes.index(tf)
        higher_tf = self.timeframes[tf_idx - 1] if tf_idx > 0 else None
        higher_chg = self.btc_change_pct.get(higher_tf, 0.0) if higher_tf else 0.0
        higher_limit = float(TF_CONFIG[higher_tf]["btc_max_drop_pct"]) if higher_tf else 999.0

        blocked = (btc_chg <= -float(cfg["btc_max_drop_pct"])) or (higher_chg <= -higher_limit)
        worst_chg = min(btc_chg, higher_chg) if higher_tf else btc_chg
        return blocked, worst_chg

    def on_kline_message(self, kline: dict) -> None:
        symbol = kline["s"]
        tf = kline["i"]
        if (symbol, tf) not in self.candles:
            return

        open_p = float(kline["o"])
        high_p = float(kline["h"])
        low_p = float(kline["l"])
        close_p = float(kline["c"])
        vol = float(kline["v"])
        is_closed = bool(kline["x"])

        with self.lock:
            if symbol == BTC_SYMBOL and open_p > 0:
                self.btc_change_pct[tf] = ((close_p - open_p) / open_p) * 100.0

            hist = self.candles[(symbol, tf)]
            if len(hist) >= 5 and open_p > 0:
                avg_vol = sum(c["vol"] for c in hist) / len(hist)
                vol_ratio = (vol / avg_vol) if avg_vol > 0 else 0.0

                recent_high = max(max(c["high"] for c in hist), high_p)
                cfg = TF_CONFIG[tf]
                change_from_open = ((close_p - open_p) / open_p) * 100.0
                drop_from_recent_high = ((recent_high - close_p) / recent_high) * 100.0 if recent_high > 0 else 0.0

                btc_blocked, btc_worst = self._is_btc_dumping(tf)
                btc_market_dump = self.btc_change_pct.get(tf, 0.0) <= -float(cfg["btc_dump_trigger_pct"])

                if change_from_open >= float(cfg["pump_pct"]) and vol_ratio >= float(cfg["vol_ratio"]):
                    if symbol != BTC_SYMBOL and btc_blocked:
                        print(f"[BTC FILTER] Пропущен PUMP {symbol} [{tf}]: BTC {btc_worst:.2f}%")
                    else:
                        self._register_signal(
                            symbol=symbol,
                            side="PUMP",
                            tf=tf,
                            price=close_p,
                            pct_metric=change_from_open,
                            vol_ratio=vol_ratio,
                            extra=f"BTC {self.btc_change_pct.get(tf, 0.0):+.2f}%",
                        )

                elif (
                    change_from_open <= -float(cfg["dump_pct"])
                    or drop_from_recent_high >= float(cfg["dump_pct"]) * 1.25
                ) and vol_ratio >= float(cfg["vol_ratio"]):
                    tag = "общий слив BTC" if btc_market_dump else f"BTC {self.btc_change_pct.get(tf, 0.0):+.2f}%"
                    self._register_signal(
                        symbol=symbol,
                        side="DUMP",
                        tf=tf,
                        price=close_p,
                        pct_metric=max(abs(change_from_open), drop_from_recent_high),
                        vol_ratio=vol_ratio,
                        extra=tag,
                    )

            if is_closed:
                hist.append({"high": high_p, "low": low_p, "vol": vol})

    def _register_signal(
        self,
        symbol: str,
        side: str,
        tf: str,
        price: float,
        pct_metric: float,
        vol_ratio: float,
        extra: str,
    ) -> None:
        key = (symbol, side)
        now = time.time()
        if now - self.last_sent_ts.get(key, 0) < ALERT_COOLDOWN_SEC:
            return

        if key not in self.pending_first_seen:
            self.pending_first_seen[key] = now

        self.pending[key][tf] = {
            "price": price,
            "pct": pct_metric,
            "vol_ratio": vol_ratio,
            "extra": extra,
        }

    def flush_due_signals(self) -> None:
        now = time.time()
        ready_keys: list[tuple[str, str]] = []

        with self.lock:
            for key, first_ts in self.pending_first_seen.items():
                if now - first_ts >= AGGREGATION_WINDOW_SEC:
                    ready_keys.append(key)

            for key in ready_keys:
                symbol, side = key
                tf_map = self.pending.pop(key, {})
                self.pending_first_seen.pop(key, None)
                if not tf_map:
                    continue

                self.last_sent_ts[key] = now
                ordered_tfs = [tf for tf in self.timeframes if tf in tf_map]
                tf_count = len(ordered_tfs)
                priority = "ВЫСОКИЙ" if tf_count >= 3 else ("СРЕДНИЙ" if tf_count == 2 else "БАЗОВЫЙ")
                title = "FUTURES ПАМП" if side == "PUMP" else "FUTURES ДАМП / РАЗВОРОТ"

                lines = [
                    f"<b>{title}: {symbol}</b> (Приоритет: <b>{priority}</b>, ТФ: <b>{tf_count}</b>)",
                    f"Таймфреймы: <code>{', '.join(ordered_tfs)}</code>",
                ]
                for tf in ordered_tfs:
                    d = tf_map[tf]
                    sign = "+" if side == "PUMP" else "-"
                    lines.append(
                        f"• <b>[{tf}]</b> цена <code>{d['price']}</code> | "
                        f"движение <b>{sign}{d['pct']:.2f}%</b> | "
                        f"объём <b>x{d['vol_ratio']:.1f}</b> ({d['extra']})"
                    )

                msg = "\n".join(lines)
                send_telegram(msg)
                print(msg.replace("<b>", "").replace("</b>", "").replace("<code>", "").replace("</code>", ""))


def run_futures_bot() -> None:
    symbols = get_top_futures_symbols(MAX_SYMBOLS)
    engine = FuturesPumpDumpEngine(symbols, TIMEFRAMES)
    print(f"Предзагрузка фьючерсной истории по {len(symbols)} парам и {len(TIMEFRAMES)} таймфреймам...")
    engine.preload_history()
    send_telegram(
        f"Binance Futures бот запущен. Пар: <b>{len(symbols)}</b>, ТФ: <code>{', '.join(TIMEFRAMES)}</code>, фильтр BTC активен."
    )

    def flusher() -> None:
        while True:
            time.sleep(2)
            try:
                engine.flush_due_signals()
            except Exception as exc:
                print(f"Ошибка при отправке сигнала: {exc}")

    threading.Thread(target=flusher, daemon=True).start()

    streams = [f"{s.lower()}@kline_{tf}" for s in symbols for tf in TIMEFRAMES]
    ws_url = FUTURES_WS_BASE + "/".join(streams)

    def on_message(_ws, message: str) -> None:
        data = json.loads(message)
        payload = data.get("data", {})
        if payload.get("e") == "kline" and "k" in payload:
            engine.on_kline_message(payload["k"])

    def on_error(_ws, error) -> None:
        print(f"WebSocket ошибка: {error}")

    def on_close(_ws, code, reason) -> None:
        print(f"WebSocket закрыт: code={code}, reason={reason}")

    while True:
        ws = websocket.WebSocketApp(
            ws_url,
            on_message=on_message,
            on_error=on_error,
            on_close=on_close,
        )
        ws.run_forever(ping_interval=20, ping_timeout=10)
        print("Переподключение к WebSocket через 5 секунд...")
        time.sleep(5)


if __name__ == "__main__":
    run_futures_bot()
