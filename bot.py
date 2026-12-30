"""
Bot Scalping v23.12 — BINANCE FUTURES FULL PAPER TRADING ENGINE
====================================================================
FULL PAPER (v23.12):
- TIDAK ADA order ke Binance, baik demo maupun akun real. Tidak butuh API key.
- Data market publik Binance Futures mainnet (harga, kline, order book).
- Trade WARM-UP (pertama): paper, TIDAK masuk statistik / weekly PnL / kill switch / learning.
  Hasilnya hanya menentukan mode: profit -> NORMAL | loss -> INVERTED.
- Trade ke-2 dan seterusnya: tetap paper, tapi MASUK statistik penuh.
- Setelah ban kill switch, bot mulai lagi dengan 1 trade warm-up.

LOGIKA STRATEGI (sama dengan v23.10/v23.11):
- Regime Flip Exit di mode NORMAL (profit -> cari arah baru, minus -> INVERTED).
- INVERTED Flip Timeout 1 jam kalau BTC berbalik melawan posisi.
- Trailing bertahap, Loss Time Limit 4 jam, TP/SL fixed USDT mengikuti margin.
- Kill switch 2 loss beruntun -> ban 3 jam. Target mingguan mengikuti margin.
- Watchdog websocket.

CATATAN: PnL adalah SIMULASI. Slippage, funding fee, dan antrean order tidak dihitung.
"""

import sys
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass

import time
import inspect
import math
import logging
import threading
import queue
from datetime import datetime, timezone, timedelta
import numpy as np
import pandas as pd
from collections import deque, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import Optional, Tuple, List, Dict, Any

from binance.client import Client
from binance import ThreadedWebsocketManager
import ta

# Client TANPA API key: hanya bisa baca data publik, mustahil mengirim order.
client = Client()

WS_MAX_QUEUE_SIZE = 2000
DEPTH_SOCKET_CHUNK = 8
MARK_PRICE_FAST = False

WITA_TZ = timezone(timedelta(hours=8))

def _create_twm():
    kwargs = {}
    try:
        params = inspect.signature(ThreadedWebsocketManager.__init__).parameters
        if "max_queue_size" in params:
            kwargs["max_queue_size"] = WS_MAX_QUEUE_SIZE
    except Exception:
        pass
    try:
        return ThreadedWebsocketManager(**kwargs)
    except Exception:
        return ThreadedWebsocketManager()

twm = _create_twm()

# ═══════════════════════════════════════════════════════════════════════════
#  CONFIGURATION
# ═══════════════════════════════════════════════════════════════════════════
LEVERAGE      = 20
ORDER_USDT    = 51.0     # MARGIN virtual per trade. TP/SL & target mingguan ikut nilai ini.
MAX_POSITIONS = 1

# True = trade pertama (dan pertama setelah ban) jadi warm-up yang tidak dihitung statistik.
# False = semua trade langsung dihitung.
WARMUP_ENABLED = True

REGIME_FLIP_EXIT_ENABLED = True
INVERTED_FLIP_TIMEOUT_ENABLED = True
INVERTED_FLIP_LOSS_SECONDS    = 3600   # 1 jam

# Strict Volume & Sideway Filters
MIN_VOLUME_RATIO = 0.85
MIN_ADX_TREND    = 20.0
MIN_ATR_PCT      = 0.003

# Scanning & Concurrency
SCAN_INTERVAL = 2.0
STATUS_PRINT_INTERVAL = 60.0
MONITOR_INT   = 0.1
BATCH_SIZE    = 15
MAX_WORKERS   = 5
SLOT_FILL_INT = 0.01

# REST API Safety
REST_MIN_INTERVAL = 0.20
REST_403_COOLDOWN = 300.0
REST_429_COOLDOWN = 60.0
REST_418_COOLDOWN = 900.0

# Scoring & Risk
MIN_SCORE             = 58
SAME_SIDE_EXTRA_SCORE = 12

# TP/SL fixed USDT, naik setiap margin +$3
BASE_MARGIN_USDT = 3.0
BASE_TP_USDT     = 1.5
BASE_SL_USDT     = 1.0
MARGIN_STEP      = 3.0
TP_STEP_USDT     = 1.5
SL_STEP_USDT     = 1.0

FEE_RATE         = 0.0004   # simulasi taker fee per sisi; cocokkan dengan tier akunmu
FEE_COMPENSATION = True

COIN_COOLDOWN_SEC     = 900     # 15 menit
MAX_LOSS_HOLD_SECONDS = 14400   # 4 jam

# Trailing bertahap: (trigger, lock) dalam fraksi jarak entry -> TP
TRAIL_STEPS = [
    (0.60, 0.30),
    (0.90, 0.50),
]
TRAIL_STR = " | ".join(f"{t*100:.0f}%->{l*100:.0f}%" for t, l in TRAIL_STEPS)

def tp_sl_usdt(margin: float = None) -> Tuple[float, float]:
    if margin is None:
        margin = ORDER_USDT
    steps = (margin - BASE_MARGIN_USDT) / MARGIN_STEP
    tp = BASE_TP_USDT + steps * TP_STEP_USDT
    sl = BASE_SL_USDT + steps * SL_STEP_USDT
    return max(tp, 0.01), max(sl, 0.01)

WEEKLY_BASE_TARGET_USDT = 2.0
WEEKLY_TARGET_STEP_USDT = 2.0

def weekly_target_usdt(margin: float = None) -> float:
    if margin is None:
        margin = ORDER_USDT
    steps = (margin - BASE_MARGIN_USDT) / MARGIN_STEP
    return max(WEEKLY_BASE_TARGET_USDT + steps * WEEKLY_TARGET_STEP_USDT, 0.01)

# Order Book
WALL_RATIO_THRESHOLD  = 2.5
WALL_DEPTH_PCT        = 0.35
WALL_PROXIMITY_PCT    = 0.005
IMBALANCE_STRONG_BULL = 0.25
IMBALANCE_STRONG_BEAR = -0.25
SPOOF_DROP_THRESHOLD  = 0.40

# Macro BTC
BTC_CRASH_THRESHOLD  = -0.003
BTC_PUMP_THRESHOLD   = 0.003
BTC_WINDOW_SEC       = 8.0
BTC_BREAKER_COOLDOWN = 120.0

# Kill Switch
CONSEC_MAX   = 2
CONSEC_PAUSE = 3 * 3600

LEARNING_WINDOW       = 200
MIN_TRADES_FOR_WEIGHT = 20

SYMBOLS = [
    "BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT",
    "ADAUSDT", "DOGEUSDT", "AVAXUSDT", "TRXUSDT", "DOTUSDT",
    "LINKUSDT", "MATICUSDT", "LTCUSDT", "ATOMUSDT", "UNIUSDT",
    "NEARUSDT", "APTUSDT", "ARBUSDT", "OPUSDT", "INJUSDT",
    "SUIUSDT", "SEIUSDT", "FETUSDT", "WLDUSDT", "AAVEUSDT",
    "ORDIUSDT", "TONUSDT", "1000PEPEUSDT", "WIFUSDT", "JUPUSDT",
    "FTMUSDT", "SANDUSDT", "MANAUSDT", "GALAUSDT", "APEUSDT",
    "CRVUSDT", "1000SHIBUSDT", "COMPUSDT", "MKRUSDT", "SNXUSDT",
]
SYMBOLS = list(dict.fromkeys(SYMBOLS))

# ═══════════════════════════════════════════════════════════════════════════
#  ORDER BOOK ENGINE
# ═══════════════════════════════════════════════════════════════════════════

class OrderBookEngine:
    def __init__(self):
        self._cache = {}
        self._history = defaultdict(lambda: deque(maxlen=10))
        self._lock = threading.Lock()

    def update(self, symbol: str, bids_raw: list, asks_raw: list, ts: float = None):
        if ts is None: ts = time.time()
        try:
            bids = [(float(p), float(q)) for p, q in bids_raw]
            asks = [(float(p), float(q)) for p, q in asks_raw]
            bids.sort(key=lambda x: x[0], reverse=True)
            asks.sort(key=lambda x: x[0])

            bid_vol = sum(q for _, q in bids)
            ask_vol = sum(q for _, q in asks)
            imbalance = (bid_vol - ask_vol) / (bid_vol + ask_vol + 1e-9)
            best_bid = bids[0][0] if bids else 0.0
            best_ask = asks[0][0] if asks else 0.0

            with self._lock:
                self._cache[symbol] = {
                    "bids": bids, "asks": asks,
                    "bid_vol": bid_vol, "ask_vol": ask_vol,
                    "imbalance": imbalance,
                    "best_bid": best_bid, "best_ask": best_ask,
                    "ts": ts
                }
                self._history[symbol].append((ts, bid_vol, ask_vol, best_bid, best_ask))
        except Exception:
            pass

    def get_book(self, symbol: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            return self._cache.get(symbol)

    def get_imbalance(self, symbol: str) -> float:
        book = self.get_book(symbol)
        return book["imbalance"] if book else 0.0

    def check_walls(self, symbol: str, current_price: float, side: str) -> Tuple[bool, str, float, float, float]:
        book = self.get_book(symbol)
        if not book:
            return False, "OK", 0.0, 0.0, 0.0

        if side == "LONG":
            asks = book["asks"]
            tot_ask = book["ask_vol"]
            if not asks or tot_ask <= 0: return False, "OK", 0.0, 0.0, 0.0
            avg_ask = tot_ask / len(asks)
            for px, qty_ in asks:
                if px >= current_price and (px - current_price) / current_price <= WALL_PROXIMITY_PCT:
                    if qty_ >= WALL_RATIO_THRESHOLD * avg_ask or qty_ >= WALL_DEPTH_PCT * tot_ask:
                        mult = qty_ / avg_ask if avg_ask > 0 else 0.0
                        return True, "SELL_WALL", px, qty_, mult

        elif side == "SHORT":
            bids = book["bids"]
            tot_bid = book["bid_vol"]
            if not bids or tot_bid <= 0: return False, "OK", 0.0, 0.0, 0.0
            avg_bid = tot_bid / len(bids)
            for px, qty_ in bids:
                if px <= current_price and (current_price - px) / current_price <= WALL_PROXIMITY_PCT:
                    if qty_ >= WALL_RATIO_THRESHOLD * avg_bid or qty_ >= WALL_DEPTH_PCT * tot_bid:
                        mult = qty_ / avg_bid if avg_bid > 0 else 0.0
                        return True, "BUY_WALL", px, qty_, mult

        return False, "OK", 0.0, 0.0, 0.0

    def detect_spoofing(self, symbol: str, side: str) -> Tuple[bool, str]:
        with self._lock:
            hist = list(self._history.get(symbol, []))
        if len(hist) < 3: return False, ""

        curr_ts, curr_b_vol, curr_a_vol, _, _ = hist[-1]
        for ts, b_vol, a_vol, _, _ in hist[:-1]:
            if 0.5 <= (curr_ts - ts) <= 2.5:
                if side == "LONG" and b_vol > 0:
                    if curr_b_vol < b_vol * (1 - SPOOF_DROP_THRESHOLD):
                        drop_pct = (1 - curr_b_vol / b_vol) * 100
                        return True, f"Bid liquidity pulled ({drop_pct:.0f}% drop in {curr_ts - ts:.1f}s)"
                elif side == "SHORT" and a_vol > 0:
                    if curr_a_vol < a_vol * (1 - SPOOF_DROP_THRESHOLD):
                        drop_pct = (1 - curr_a_vol / a_vol) * 100
                        return True, f"Ask liquidity pulled ({drop_pct:.0f}% drop in {curr_ts - ts:.1f}s)"
        return False, ""

order_book = OrderBookEngine()

# ═══════════════════════════════════════════════════════════════════════════
#  MACRO BTC ENGINE
# ═══════════════════════════════════════════════════════════════════════════

class BTCMacroEngine:
    def __init__(self):
        self.tick_history = deque(maxlen=150)
        self.breaker = {"active": False, "type": "NONE", "until": 0.0, "delta": 0.0, "trigger_ts": 0.0}
        self.last_price = 0.0
        self.lock = threading.Lock()

    def update_tick(self, price: float, ts: float = None):
        if ts is None: ts = time.time()
        with self.lock:
            self.last_price = price
            self.tick_history.append((ts, price))

            cutoff = ts - BTC_WINDOW_SEC
            baseline_price = None
            for t_ts, t_px in self.tick_history:
                if t_ts >= cutoff:
                    baseline_price = t_px
                    break

            if baseline_price and baseline_price > 0:
                delta = (price - baseline_price) / baseline_price
                if delta <= BTC_CRASH_THRESHOLD and not (self.breaker["active"] and self.breaker["type"] == "CRASH"):
                    self.breaker = {"active": True, "type": "CRASH", "until": ts + BTC_BREAKER_COOLDOWN,
                                    "delta": delta, "trigger_ts": ts}
                    print(f"\n  🚨 [BTC FLASH CRASH] Drop: {delta*100:+.2f}% | Altcoin LONGs LOCKED {BTC_BREAKER_COOLDOWN:.0f}s!")
                elif delta >= BTC_PUMP_THRESHOLD and not (self.breaker["active"] and self.breaker["type"] == "PUMP"):
                    self.breaker = {"active": True, "type": "PUMP", "until": ts + BTC_BREAKER_COOLDOWN,
                                    "delta": delta, "trigger_ts": ts}
                    print(f"\n  🚀 [BTC FLASH PUMP] Surge: {delta*100:+.2f}% | Altcoin SHORTs LOCKED {BTC_BREAKER_COOLDOWN:.0f}s!")

    def check_veto(self, side: str, now: float = None) -> Tuple[bool, str]:
        if now is None: now = time.time()
        with self.lock:
            if self.breaker["active"]:
                if now < self.breaker["until"]:
                    rem = self.breaker["until"] - now
                    b_type = self.breaker["type"]
                    if b_type == "CRASH" and side == "LONG":
                        return True, f"BTC Flash Crash active ({rem:.0f}s left)"
                    elif b_type == "PUMP" and side == "SHORT":
                        return True, f"BTC Flash Pump active ({rem:.0f}s left)"
                else:
                    self.breaker["active"] = False
                    self.breaker["type"] = "NONE"
        return False, "OK"

btc_macro = BTCMacroEngine()
_btc_macro = {"regime": "UNKNOWN"}

# ═══════════════════════════════════════════════════════════════════════════
#  ABSORPTION
# ═══════════════════════════════════════════════════════════════════════════

class AbsorptionDetector:
    @staticmethod
    def detect(df: pd.DataFrame) -> Tuple[bool, bool, str]:
        if df is None or len(df) < 25: return False, False, ""
        row = df.iloc[-2]

        vol_spike = row.get("vr", 1.0) >= 1.4
        rng = row.get("rng", 1.0)
        low = row.get("low", 0.0)
        high = row.get("high", 0.0)
        close = row.get("close", 0.0)
        delta_ratio = row.get("delta_ratio", 0.0)
        buy_ratio = row.get("br", 0.5)
        lw_ratio = row.get("lower_wick_ratio", 0.0)
        uw_ratio = row.get("upper_wick_ratio", 0.0)

        heavy_seller = (delta_ratio < -0.20) or (buy_ratio < 0.40)
        close_held_bull = close >= (low + 0.45 * rng)
        bull_absorb = vol_spike and heavy_seller and (lw_ratio >= 0.38 or close_held_bull)

        heavy_buyer = (delta_ratio > 0.20) or (buy_ratio > 0.60)
        close_held_bear = close <= (high - 0.45 * rng)
        bear_absorb = vol_spike and heavy_buyer and (uw_ratio >= 0.38 or close_held_bear)

        details = []
        if bull_absorb: details.append("BullAbsorb")
        if bear_absorb: details.append("BearAbsorb")
        return bull_absorb, bear_absorb, " ".join(details)

# ═══════════════════════════════════════════════════════════════════════════
#  RISK MANAGEMENT
# ═══════════════════════════════════════════════════════════════════════════

class DynamicRiskManager:
    @staticmethod
    def calculate_levels(entry_price: float, execution_side: str, atr: float, quantity: float = None) -> Dict[str, float]:
        atr_pct = (atr / entry_price) if entry_price > 0 else 0.0
        tp_usdt, sl_usdt = tp_sl_usdt()

        if quantity and quantity > 0 and entry_price > 0:
            notional = quantity * entry_price
        else:
            notional = ORDER_USDT * LEVERAGE

        fee_total = notional * FEE_RATE * 2 if FEE_COMPENSATION else 0.0
        tp_pct = (tp_usdt + fee_total) / notional
        sl_pct = max(sl_usdt - fee_total, sl_usdt * 0.2) / notional

        if execution_side == "LONG":
            tp_price = entry_price * (1 + tp_pct)
            sl_price = entry_price * (1 - sl_pct)
        else:
            tp_price = entry_price * (1 - tp_pct)
            sl_price = entry_price * (1 + sl_pct)

        return {"tp_pct": tp_pct, "sl_pct": sl_pct, "tp_price": tp_price, "sl_price": sl_price,
                "tp_usdt": tp_usdt, "sl_usdt": sl_usdt, "atr_pct": atr_pct}

# ═══════════════════════════════════════════════════════════════════════════
#  MARKET REGIME
# ═══════════════════════════════════════════════════════════════════════════

class MarketRegime:
    REGIME_TRENDING_BULL = "TRENDING_BULL"
    REGIME_TRENDING_BEAR = "TRENDING_BEAR"
    REGIME_RANGE         = "RANGE"
    REGIME_VOLATILE      = "VOLATILE"
    REGIME_EXHAUSTION    = "EXHAUSTION"

    @staticmethod
    def detect(df: pd.DataFrame) -> Tuple[str, float, float]:
        if df is None or len(df) < 55: return MarketRegime.REGIME_RANGE, 0, 0
        row, prev = df.iloc[-2], df.iloc[-3]
        close = row["close"]
        e5, e9, e21, e50 = row["e5"], row["e9"], row["e21"], row["e50"]
        atr, atr_prev = row["atr"], prev["atr"]
        adx = row["adx"]
        bull_stack = close > e5 > e9 > e21 > e50
        bear_stack = close < e5 < e9 < e21 < e50
        mild_bull  = close > e9 > e21
        mild_bear  = close < e9 < e21
        strong_trend      = adx > 20
        very_strong_trend = adx > 30
        atr_expand   = (atr / atr_prev) > 1.2 if atr_prev > 0 else False
        atr_collapse = (atr / atr_prev) < 0.8 if atr_prev > 0 else False
        m5, m5_prev = row["m5"], prev["m5"]
        decelerating = (abs(m5) < abs(m5_prev)) if not np.isnan(m5_prev) else False

        if very_strong_trend and bull_stack: return MarketRegime.REGIME_TRENDING_BULL, min(adx, 100), 1.0
        elif very_strong_trend and bear_stack: return MarketRegime.REGIME_TRENDING_BEAR, min(adx, 100), -1.0
        elif strong_trend and (bull_stack or mild_bull): return MarketRegime.REGIME_TRENDING_BULL, min(adx, 80), 0.7
        elif strong_trend and (bear_stack or mild_bear): return MarketRegime.REGIME_TRENDING_BEAR, min(adx, 80), -0.7
        elif atr_expand and adx < 20: return MarketRegime.REGIME_VOLATILE, 50, 0
        elif (atr_collapse and decelerating) or (20 <= adx < 30 and decelerating): return MarketRegime.REGIME_EXHAUSTION, 40, (1 if m5 > 0 else -1)
        else: return MarketRegime.REGIME_RANGE, 30, 0

# ═══════════════════════════════════════════════════════════════════════════
#  SCORING ENGINE
# ═══════════════════════════════════════════════════════════════════════════

class SignalWeights:
    def __init__(self):
        self.weights = {
            "ema_bull_stack": 30, "ema_mild_bull": 20, "ema_weak_bull": 12,
            "mom_strong": 25, "mom_moderate": 15,
            "macd_cross_up": 22, "macd_strengthen": 15,
            "orderflow_delta_bull": 25, "orderflow_buy_high": 15,
            "absorption_bull": 35, "orderbook_imbalance_bull": 20,
            "rsi_bull_flow": 15, "rsi_extreme_ob": 10,
            "ema_bear_stack": 30, "ema_mild_bear": 20, "ema_weak_bear": 12,
            "mom_strong_neg": 25, "mom_moderate_neg": 15,
            "macd_cross_down": 22, "macd_strengthen_neg": 15,
            "orderflow_delta_bear": 25, "orderflow_sell_high": 15,
            "absorption_bear": 35, "orderbook_imbalance_bear": 20,
            "rsi_bear_flow": 15, "rsi_extreme_os": 10,
        }
        self.history = defaultdict(list)
        self.adaptive_enabled = True

    def record_outcome(self, signals: List[str], won: bool):
        for sig in signals:
            base = sig.split('[')[0].strip()
            if base in self.weights:
                self.history[base].append(1 if won else 0)
                if len(self.history[base]) > LEARNING_WINDOW:
                    self.history[base] = self.history[base][-LEARNING_WINDOW:]

    def get_adjusted_weight(self, signal_name: str) -> float:
        if not self.adaptive_enabled: return self.weights.get(signal_name, 10)
        base = signal_name.split('[')[0].strip()
        hist = self.history.get(base, [])
        if len(hist) < MIN_TRADES_FOR_WEIGHT: return self.weights.get(base, 10)
        return self.weights.get(base, 10) * max(0.5, min(1.5, 0.5 + sum(hist) / len(hist)))

class SignalScorer:
    def __init__(self, signal_weights: SignalWeights):
        self.weights = signal_weights

    def get_signal(self, df: pd.DataFrame, symbol: str = None) -> Tuple[Optional[str], int, List[str], float, str, float]:
        if df is None or len(df) < 55:
            return None, 0, [], 0.0, "UNKNOWN", 0.0

        regime, _, bias = MarketRegime.detect(df)
        long_score, long_sigs = self._score_long(df, symbol)
        short_score, short_sigs = self._score_short(df, symbol)
        atr = df["atr"].iloc[-2]

        btc_reg = _btc_macro.get("regime", "UNKNOWN")
        if btc_reg == MarketRegime.REGIME_TRENDING_BULL:
            long_score += 10; long_sigs.append("BTC_BullTrend[+10]")
            short_score -= 20
        elif btc_reg == MarketRegime.REGIME_TRENDING_BEAR:
            short_score += 10; short_sigs.append("BTC_BearTrend[+10]")
            long_score -= 20

        if long_score >= MIN_SCORE and long_score >= short_score:
            return "LONG", long_score, long_sigs, atr, regime, bias
        elif short_score >= MIN_SCORE and short_score > long_score:
            return "SHORT", short_score, short_sigs, atr, regime, bias
        return None, max(long_score, short_score), [], atr, regime, bias

    def _score_long(self, df: pd.DataFrame, symbol: str) -> Tuple[int, List[str]]:
        row, prev, prev2 = df.iloc[-2], df.iloc[-3], df.iloc[-4]
        score, signals = 0, []
        p, e5, e9, e21, e50 = row["close"], row["e5"], row["e9"], row["e21"], row["e50"]
        W = self.weights.get_adjusted_weight

        if p > e5 > e9 > e21 > e50: w = W("ema_bull_stack"); score += w; signals.append(f"EMA5↑[{w:.0f}]")
        elif p > e5 > e9 > e21: w = W("ema_mild_bull"); score += w; signals.append(f"EMA4↑[{w:.0f}]")
        elif p > e5 > e9: w = W("ema_weak_bull"); score += w; signals.append(f"EMA3↑[{w:.0f}]")

        if row["m5"] > 0.003: w = W("mom_strong"); score += w; signals.append(f"Mom+{row['m5']*100:.1f}%↑[{w:.0f}]")
        elif row["m5"] > 0.0015: w = W("mom_moderate"); score += w; signals.append(f"Mom+{row['m5']*100:.1f}%↑[{w:.0f}]")

        if prev["mh"] <= 0 and row["mh"] > 0: w = W("macd_cross_up"); score += w; signals.append(f"MACD_X↑[{w:.0f}]")
        elif row["mh"] > 0 and row["mh"] > prev["mh"] > prev2["mh"]: w = W("macd_strengthen"); score += w; signals.append(f"MACD↑↑[{w:.0f}]")

        delta_ratio = row.get("delta_ratio", 0.0)
        buy_ratio = row.get("br", 0.5)
        if delta_ratio > 0.20: w = W("orderflow_delta_bull"); score += w; signals.append(f"ΔBuy+{delta_ratio*100:.0f}%[{w:.0f}]")
        elif buy_ratio > 0.55: w = W("orderflow_buy_high"); score += w; signals.append(f"TakerBuy{buy_ratio*100:.0f}%[{w:.0f}]")

        if AbsorptionDetector.detect(df)[0]:
            w = W("absorption_bull"); score += w; signals.append(f"BullAbsorb[{w:.0f}]")

        if symbol:
            imb = order_book.get_imbalance(symbol)
            if imb > IMBALANCE_STRONG_BULL:
                w = W("orderbook_imbalance_bull"); score += w; signals.append(f"BAI+{imb*100:.0f}%[{w:.0f}]")

        if 48 <= row["rsi"] <= 68: w = W("rsi_bull_flow"); score += w; signals.append(f"RSI{row['rsi']:.0f}[{w:.0f}]")
        elif row["rsi"] > 68: w = W("rsi_extreme_ob"); score += w; signals.append(f"RSI{row['rsi']:.0f}OB[{w:.0f}]")

        return score, signals

    def _score_short(self, df: pd.DataFrame, symbol: str) -> Tuple[int, List[str]]:
        row, prev, prev2 = df.iloc[-2], df.iloc[-3], df.iloc[-4]
        score, signals = 0, []
        p, e5, e9, e21, e50 = row["close"], row["e5"], row["e9"], row["e21"], row["e50"]
        W = self.weights.get_adjusted_weight

        if p < e5 < e9 < e21 < e50: w = W("ema_bear_stack"); score += w; signals.append(f"EMA5↓[{w:.0f}]")
        elif p < e5 < e9 < e21: w = W("ema_mild_bear"); score += w; signals.append(f"EMA4↓[{w:.0f}]")
        elif p < e5 < e9: w = W("ema_weak_bear"); score += w; signals.append(f"EMA3↓[{w:.0f}]")

        if row["m5"] < -0.003: w = W("mom_strong_neg"); score += w; signals.append(f"Mom{row['m5']*100:.1f}%↓[{w:.0f}]")
        elif row["m5"] < -0.0015: w = W("mom_moderate_neg"); score += w; signals.append(f"Mom{row['m5']*100:.1f}%↓[{w:.0f}]")

        if prev["mh"] >= 0 and row["mh"] < 0: w = W("macd_cross_down"); score += w; signals.append(f"MACD_X↓[{w:.0f}]")
        elif row["mh"] < 0 and row["mh"] < prev["mh"] < prev2["mh"]: w = W("macd_strengthen_neg"); score += w; signals.append(f"MACD↓↓[{w:.0f}]")

        delta_ratio = row.get("delta_ratio", 0.0)
        buy_ratio = row.get("br", 0.5)
        if delta_ratio < -0.20: w = W("orderflow_delta_bear"); score += w; signals.append(f"ΔSell{delta_ratio*100:.0f}%[{w:.0f}]")
        elif buy_ratio < 0.45: w = W("orderflow_sell_high"); score += w; signals.append(f"TakerSell{(1-buy_ratio)*100:.0f}%[{w:.0f}]")

        if AbsorptionDetector.detect(df)[1]:
            w = W("absorption_bear"); score += w; signals.append(f"BearAbsorb[{w:.0f}]")

        if symbol:
            imb = order_book.get_imbalance(symbol)
            if imb < IMBALANCE_STRONG_BEAR:
                w = W("orderbook_imbalance_bear"); score += w; signals.append(f"BAI{imb*100:.0f}%[{w:.0f}]")

        if 32 <= row["rsi"] <= 52: w = W("rsi_bear_flow"); score += w; signals.append(f"RSI{row['rsi']:.0f}[{w:.0f}]")
        elif row["rsi"] < 32: w = W("rsi_extreme_os"); score += w; signals.append(f"RSI{row['rsi']:.0f}OS[{w:.0f}]")

        return score, signals

# ═══════════════════════════════════════════════════════════════════════════
#  TRADE RECORDS & LEARNING
# ═══════════════════════════════════════════════════════════════════════════

@dataclass
class TradeRecord:
    symbol:       str
    direction:    str
    entry_price:  float
    exit_price:   float
    pnl:          float
    won:          bool
    regime:       str
    signals:      List[str]
    score:        float
    atr_entry:    float
    hold_seconds: float
    exit_reason:  str
    peak_pct:     float
    timestamp:    float = field(default_factory=time.time)

class LearningLayer:
    def __init__(self, signal_weights: SignalWeights):
        self.signal_weights  = signal_weights
        self.trades          = []
        self.stats_by_regime = defaultdict(lambda: {"wins": 0, "losses": 0, "pnl": 0.0})
        self.stats_by_symbol = defaultdict(lambda: {"wins": 0, "losses": 0})

    def add_trade(self, trade: TradeRecord):
        self.trades.append(trade)
        r = trade.regime
        self.stats_by_regime[r]["wins"]   += 1 if trade.won else 0
        self.stats_by_regime[r]["losses"] += 0 if trade.won else 1
        self.stats_by_regime[r]["pnl"]    += trade.pnl
        self.stats_by_symbol[trade.symbol]["wins"]   += 1 if trade.won else 0
        self.stats_by_symbol[trade.symbol]["losses"] += 0 if trade.won else 1
        self.signal_weights.record_outcome(trade.signals, trade.won)
        if len(self.trades) > 1000: self.trades = self.trades[-500:]

# ═══════════════════════════════════════════════════════════════════════════
#  GLOBAL STATE & UTILITIES
# ═══════════════════════════════════════════════════════════════════════════

_precision_cache = {}
_ticker_cache    = {}
_ticker_ts       = 0
_lock            = threading.Lock()
_executor        = ThreadPoolExecutor(max_workers=MAX_WORKERS)
_rescan_q        = queue.Queue()
_hot_syms        = deque(maxlen=30)
_coin_cooldown   = {}

_ws_mark_price   = {}
_kline_cache     = {}
_kline_lock      = threading.Lock()
_ws_ticker_cache = {}
_ws_ticker_ts    = 0
_ws_last_msg_ts  = time.time()
WS_STALE_SEC     = 30
MARKPRICE_FRESH_SEC = 10

_ks    = {"active": False, "reason": "", "resume": 0, "consec": 0, "daily": 0.0, "day_reset": 0}
_stats = {
    "trades": 0, "wins": 0, "losses": 0, "pnl": 0.0, "best": 0.0, "worst": 0.0,
    "ath_pnl": 0.0, "atl_pnl": 0.0,
    "hard_sl": 0, "tp_exit": 0, "time_limit_exit": 0, "trail_exit": 0, "regime_block": 0,
    "wall_veto": 0, "btc_breaker_veto": 0, "spoof_veto": 0, "absorb_entries": 0,
    "low_vol_veto": 0, "same_side_veto": 0,
}

_weekly_pnl = 0.0
_current_iso_year, _current_iso_week, _ = datetime.now(tz=WITA_TZ).isocalendar()

def weekly_target_check() -> Tuple[bool, str]:
    global _weekly_pnl, _current_iso_year, _current_iso_week
    iso_year, iso_week, _ = datetime.now(tz=WITA_TZ).isocalendar()

    if (iso_year, iso_week) != (_current_iso_year, _current_iso_week):
        print(f"\n  🔄 [WEEKLY RESET] Minggu {_current_iso_week} -> {iso_week}. Reset PnL Mingguan dari {_weekly_pnl:+.4f}U ke $0.00.")
        _weekly_pnl = 0.0
        _current_iso_year, _current_iso_week = iso_year, iso_week

    target = weekly_target_usdt()
    if _weekly_pnl >= target:
        return True, f"Target Mingguan Tercapai (+{_weekly_pnl:.4f}U / Target ${target:.2f}U)"
    return False, ""

is_logic_inverted = False
_inverted_forced_side = None
_last_failed_execution_side = None
_regime_prefer_side = None
_warmup_phase = WARMUP_ENABLED   # True = trade berikutnya adalah warm-up (tidak dihitung)

live_positions = {}   # posisi VIRTUAL
trade_log      = []
signal_weights = SignalWeights()
scorer         = SignalScorer(signal_weights)
learning       = LearningLayer(signal_weights)

_last_err_print = defaultdict(float)
_rest_lock = threading.Lock()
_rest_last_ts = 0.0
_rest_block_until = 0.0
_rest_price_cache = {}

def _log_err(tag, e, cooldown=10):
    now = time.time()
    if now - _last_err_print[tag] > cooldown:
        print(f"  ⚠️ [{tag}] {type(e).__name__}: {e}")
        _last_err_print[tag] = now

def _rest_call(tag, fn, *args, retries=1, **kwargs):
    """REST publik dengan rate limit sederhana."""
    global _rest_last_ts, _rest_block_until
    last_exc = None
    for attempt in range(retries + 1):
        with _rest_lock:
            wait = max(0.0, _rest_block_until - time.time())
            if wait > 0: time.sleep(wait)
            gap = time.time() - _rest_last_ts
            if gap < REST_MIN_INTERVAL: time.sleep(REST_MIN_INTERVAL - gap)
            _rest_last_ts = time.time()
        try:
            return fn(*args, **kwargs)
        except Exception as e:
            last_exc = e
            msg = str(e).upper()
            now = time.time()
            if "418" in msg:
                _rest_block_until = max(_rest_block_until, now + REST_418_COOLDOWN)
                break
            if "403" in msg or "REQUEST BLOCKED" in msg:
                _rest_block_until = max(_rest_block_until, now + REST_403_COOLDOWN)
                break
            if "429" in msg:
                _rest_block_until = max(_rest_block_until, now + REST_429_COOLDOWN)
                break
            if attempt < retries: time.sleep(min(2.0, 0.5 * (2 ** attempt)))
    if last_exc is not None: raise last_exc
    raise RuntimeError(f"REST call failed: {tag}")

def get_precision(symbol: str) -> int:
    if symbol in _precision_cache:
        return _precision_cache[symbol]
    try:
        info = _rest_call(f"precision_{symbol}", client.futures_exchange_info)
        for s in info["symbols"]:
            _precision_cache[s["symbol"]] = int(s["quantityPrecision"])
    except Exception as e:
        _log_err("precision", e)
    return _precision_cache.get(symbol, 2)

def qty(symbol: str, price: float) -> float:
    raw = (ORDER_USDT * LEVERAGE) / price
    p = get_precision(symbol)
    return round(raw, p) if p > 0 else math.floor(raw)

def price_live(symbol: str) -> float:
    cached = _ws_mark_price.get(symbol)
    if cached:
        px, ts = cached
        if px > 0 and (time.time() - ts) < MARKPRICE_FRESH_SEC:
            return px

    old = _rest_price_cache.get(symbol)
    if old and (time.time() - old[1]) < 1.0:
        return old[0]

    try:
        px = float(_rest_call(f"price_live_{symbol}", client.futures_symbol_ticker, symbol=symbol)["price"])
        _rest_price_cache[symbol] = (px, time.time())
        return px
    except Exception as e:
        _log_err(f"price_live_{symbol}", e)
        return 0.0

def tickers_all():
    global _ticker_cache, _ticker_ts
    now = time.time()
    if _ws_ticker_cache and (now - _ws_ticker_ts) < 15:
        return _ws_ticker_cache
    if _ticker_cache and (now - _ticker_ts) < 15:
        return _ticker_cache
    try:
        raw = _rest_call("futures_ticker", client.futures_ticker, retries=1)
        _ticker_cache = {
            t["symbol"]: {"pct": float(t["priceChangePercent"]), "vol": float(t["quoteVolume"]),
                          "last": float(t["lastPrice"])} for t in raw
        }
        _ticker_ts = now
    except Exception as e:
        _log_err("tickers_all", e)
    return _ticker_cache

def _compute_indicators(df):
    close, high, low = df["close"], df["high"], df["low"]
    volume = df["volume"].replace(0, 1e-9)
    tbbase = df["tbbase"]

    df["rsi"] = ta.momentum.RSIIndicator(close, 14).rsi()
    df["mh"]  = ta.trend.MACD(close, 12, 26, 9).macd_diff()
    df["e5"]  = ta.trend.EMAIndicator(close, 5).ema_indicator()
    df["e9"]  = ta.trend.EMAIndicator(close, 9).ema_indicator()
    df["e21"] = ta.trend.EMAIndicator(close, 21).ema_indicator()
    df["e50"] = ta.trend.EMAIndicator(close, 50).ema_indicator()
    df["atr"] = ta.volatility.AverageTrueRange(high, low, close, 14).average_true_range()
    df["adx"] = ta.trend.ADXIndicator(high, low, close, 14).adx()

    df["vm"] = volume.rolling(20).mean()
    df["vr"] = volume / df["vm"].replace(0, 1e-9)

    taker_sell = (volume - tbbase).clip(lower=0)
    df["delta"] = tbbase - taker_sell
    df["delta_ratio"] = df["delta"] / volume
    df["br"]  = tbbase / volume
    df["cvd"] = df["delta"].rolling(10).sum()

    df["rng"] = (high - low).replace(0, 1e-9)
    df["upper_wick"] = high - df[["close", "open"]].max(axis=1)
    df["lower_wick"] = df[["close", "open"]].min(axis=1) - low
    df["body"] = (close - df["open"]).abs()
    df["lower_wick_ratio"] = df["lower_wick"] / df["rng"]
    df["upper_wick_ratio"] = df["upper_wick"] / df["rng"]

    df["m5"] = (close - close.shift(5)) / close.shift(5)
    return df

def run_ta(df):
    if "delta_ratio" not in df.columns or "rsi" not in df.columns:
        df = _compute_indicators(df)
    return df

def _bootstrap_klines(symbol, interval, limit=100):
    try:
        kl = _rest_call(f"bootstrap_klines_{symbol}", client.futures_klines, symbol=symbol, interval=interval, limit=limit)
        df = pd.DataFrame(kl, columns=["time","open","high","low","close","volume","ct","qv","trades","tbbase","tbquote","ignore"])
        for c in ["open","high","low","close","volume","tbbase","tbquote"]: df[c] = df[c].astype(float)
        df = _compute_indicators(df)
        with _kline_lock: _kline_cache[symbol] = df
        return df
    except Exception as e:
        _log_err(f"bootstrap_klines_{symbol}", e)
        return None

def _append_kline_from_ws(symbol, k):
    try:
        base_cols = ["time","open","high","low","close","volume","ct","qv","trades","tbbase","tbquote","ignore"]
        new_row = {
            "time": int(k["t"]), "open": float(k["o"]), "high": float(k["h"]), "low": float(k["l"]),
            "close": float(k["c"]), "volume": float(k["v"]), "ct": int(k["T"]), "qv": float(k.get("q", 0)),
            "trades": int(k.get("n", 0)), "tbbase": float(k.get("V", 0)), "tbquote": float(k.get("Q", 0)),
            "ignore": 0,
        }
        with _kline_lock:
            df = _kline_cache.get(symbol)
            if df is None: return
            if len(df) > 0 and int(df.iloc[-1]["time"]) == new_row["time"]:
                df = df.iloc[:-1]
            df_base = df[base_cols] if all(c in df.columns for c in base_cols) else df
            df_base = pd.concat([df_base, pd.DataFrame([new_row])], ignore_index=True)
            if len(df_base) > 300: df_base = df_base.iloc[-300:].reset_index(drop=True)
            _kline_cache[symbol] = _compute_indicators(df_base)
    except Exception as e:
        _log_err(f"append_kline_{symbol}", e)

def ohlcv(symbol, interval, limit=100):
    with _kline_lock:
        df = _kline_cache.get(symbol)
    if df is not None: return df
    return _bootstrap_klines(symbol, interval, limit)

def _reset_mode_after_pause():
    global is_logic_inverted, _inverted_forced_side, _last_failed_execution_side, _warmup_phase, _regime_prefer_side
    is_logic_inverted = False
    _inverted_forced_side = None
    _last_failed_execution_side = None
    _regime_prefer_side = None
    _warmup_phase = WARMUP_ENABLED

def ks_check():
    k, now = _ks, time.time()
    if k["active"] and now >= k["resume"]: k["active"], k["consec"] = False, 0
    if k["active"]: return True, k["reason"]
    day = now - (now % 86400)
    if day > k["day_reset"]: k["daily"], k["day_reset"] = 0.0, day
    if k["consec"] >= CONSEC_MAX:
        k["active"], k["reason"], k["resume"] = True, f"consec({k['consec']})", now + CONSEC_PAUSE
        _reset_mode_after_pause()
        print(f"\n  🚨 [KILL SWITCH] {k['consec']} loss beruntun — trading di-BAN {CONSEC_PAUSE/3600:.1f} jam.")
        return True, k["reason"]
    return False, ""

def ks_upd(pnl):
    _ks["daily"] += pnl
    _ks["consec"] = 0 if pnl >= 0 else _ks["consec"] + 1

# ═══════════════════════════════════════════════════════════════════════════
#  PAPER EXECUTION ENGINE (TANPA ORDER API)
# ═══════════════════════════════════════════════════════════════════════════

def live_open(orig_direction, score, sigs, price, atr, regime, bias, sym, risk_profile):
    """Buka posisi VIRTUAL dengan harga market real."""
    global _regime_prefer_side

    if weekly_target_check()[0] or orig_direction not in ("LONG", "SHORT"):
        return

    if is_logic_inverted and _inverted_forced_side:
        execution_side, entry_mode = _inverted_forced_side, "INVERTED"
    else:
        execution_side = orig_direction
        entry_mode = "INVERTED" if is_logic_inverted else "NORMAL"

    with _lock:
        if sym in live_positions or len(live_positions) >= MAX_POSITIONS:
            return
        live_positions[sym] = {"_r": True}
        warmup = _warmup_phase
        _regime_prefer_side = None

    px_now = price_live(sym)
    if px_now > 0: price = px_now

    try:
        q_val = qty(sym, price)
        if q_val <= 0: raise ValueError("quantity <= 0")
        risk = DynamicRiskManager.calculate_levels(price, execution_side, atr, quantity=q_val)
    except Exception as e:
        _log_err(f"open_{sym}", e)
        with _lock: live_positions.pop(sym, None)
        return

    open_ts = time.time()
    pos = {
        "side": execution_side, "orig_signal": orig_direction,
        "entry": price, "qty": q_val,
        "open_time": open_ts,
        "open_time_wita": datetime.fromtimestamp(open_ts, tz=WITA_TZ).strftime("%H:%M:%S"),
        "score": score, "sigs": sigs, "atr": atr, "regime": regime, "bias": bias,
        "tp_pct": risk["tp_pct"], "sl_pct": risk["sl_pct"],
        "tp_price": risk["tp_price"], "sl_price": risk["sl_price"],
        "tp_usdt": risk["tp_usdt"], "sl_usdt": risk["sl_usdt"],
        "mode": entry_mode,
        "warmup": warmup,
        "loss_since": None,
        "trailed": False,
        "trail_stage": 0,
        "btc_regime_entry": _btc_macro.get("regime", "UNKNOWN"),
    }

    with _lock:
        live_positions[sym] = pos

    tag = "PAPER WARM-UP" if warmup else "PAPER"
    d = "🟢" if execution_side == "LONG" else "🔴"
    print(
        f"\n  📝{d} [{tag} ENTRY] {sym} EXEC:{execution_side} (Signal:{orig_direction} | Mode:{entry_mode}) @{price:.6g} | "
        f"QTY:{q_val:.8g} | TP:+{risk['tp_usdt']:.2f}U @{risk['tp_price']:.6g} | "
        f"SL:-{risk['sl_usdt']:.2f}U @{risk['sl_price']:.6g} | In:{pos['open_time_wita']} WITA"
    )

    if not warmup:
        _stats["trades"] += 1
        if any("Absorb" in s for s in sigs): _stats["absorb_entries"] += 1

def _update_mode(side, pnl):
    """Flip mode NORMAL/INVERTED berdasarkan hasil trade."""
    global is_logic_inverted, _inverted_forced_side, _last_failed_execution_side

    if pnl >= 0:
        _last_failed_execution_side = None
        mode = "INVERTED" if is_logic_inverted else "NORMAL"
        forced = f" (Locked:{_inverted_forced_side})" if _inverted_forced_side else ""
        print(f"  ✅ [LOGIC STABLE] Posisi {side} PROFIT ({pnl:+.4f}U)! Mode Tetap: {mode}{forced}")
        return

    _last_failed_execution_side = side
    if not is_logic_inverted:
        is_logic_inverted = True
        _inverted_forced_side = "LONG" if side == "SHORT" else "SHORT"
        print(f"  🔄 [MODE CHANGE] NORMAL {side} LOSS ({pnl:+.4f}U)! Pindah ke INVERTED — KUNCI arah: {_inverted_forced_side}")
    else:
        is_logic_inverted = False
        _inverted_forced_side = None
        print(f"  🔄 [MODE CHANGE] INVERTED {side} LOSS ({pnl:+.4f}U)! Pindah ke NORMAL — arah sesuai sinyal.")

def _release_slot(sym):
    with _lock:
        live_positions.pop(sym, None)
    _hot_syms.appendleft(sym)
    _rescan_q.put(1)

def live_close(sym, reason, price=None):
    """Tutup posisi VIRTUAL. Warm-up tidak dicatat ke statistik; trade lainnya dicatat penuh."""
    global _weekly_pnl, _warmup_phase

    with _lock:
        pos = live_positions.get(sym)
        if pos is None or pos.get("_r") or pos.get("_closing"):
            return
        pos["_closing"] = True

    side, q_val, entry = pos["side"], pos["qty"], pos["entry"]
    warmup = pos["warmup"]
    entry_mode = pos["mode"]

    px = price_live(sym)
    if px <= 0:
        px = price if (price is not None and price > 0) else entry

    gross_pnl = (px - entry) * q_val if side == "LONG" else (entry - px) * q_val
    pct = ((px - entry) if side == "LONG" else (entry - px)) / entry * 100
    fee_total = (entry * q_val + px * q_val) * FEE_RATE
    pnl = gross_pnl - fee_total
    won = pnl >= 0

    close_ts = time.time()
    hold = close_ts - pos["open_time"]
    close_wita = datetime.fromtimestamp(close_ts, tz=WITA_TZ).strftime("%H:%M:%S")
    _coin_cooldown[sym] = close_ts + COIN_COOLDOWN_SEC

    # Mode diupdate untuk semua trade, termasuk warm-up
    _update_mode(side, pnl)
    if warmup:
        _warmup_phase = False
        print("  📝 Warm-up selesai — trade berikutnya MASUK statistik (tetap paper).")

    tag = "PAPER WARM-UP" if warmup else "PAPER"
    note = " | (TIDAK dicatat ke statistik)" if warmup else ""
    print(
        f"  📝{'🟢' if won else '🔴'} [{tag} EXIT] {sym} {side} CLOSE [{entry_mode}] — {reason} | "
        f"{entry:.6g}→{px:.6g} ({pct:+.3f}%) hold:{hold:.0f}s | PnL Net:{pnl:+.5f}U "
        f"(Gross:{gross_pnl:+.5f} Fee:{fee_total:.5f}) | Out:{close_wita} WITA{note}"
    )

    trade_log.append({
        "sym": sym, "side": side, "entry": round(entry, 7), "exit": round(px, 7),
        "pnl": round(pnl, 5), "gross": round(gross_pnl, 5), "fee": round(fee_total, 5),
        "reason": reason, "hold": int(hold),
        "in_wita": pos["open_time_wita"], "out_wita": close_wita,
        "mode": "WARMUP" if warmup else entry_mode,
    })

    if warmup:
        _release_slot(sym)
        return

    learning.add_trade(TradeRecord(
        symbol=sym, direction=side, entry_price=entry, exit_price=px,
        pnl=pnl, won=won, regime=pos.get("regime", "UNKNOWN"),
        signals=pos.get("sigs", []), score=pos.get("score", 0),
        atr_entry=pos.get("atr", 0), hold_seconds=hold, exit_reason=reason, peak_pct=0.0
    ))

    _stats["pnl"] += pnl
    _weekly_pnl += pnl
    _stats["ath_pnl"] = max(_stats["ath_pnl"], _stats["pnl"])
    _stats["atl_pnl"] = min(_stats["atl_pnl"], _stats["pnl"])
    ks_upd(pnl)

    if won:
        _stats["wins"] += 1
        _stats["best"] = max(_stats["best"], pnl)
    else:
        _stats["losses"] += 1
        _stats["worst"] = min(_stats["worst"], pnl)

    if reason == "SL": _stats["hard_sl"] += 1
    elif reason == "TP": _stats["tp_exit"] += 1
    elif reason in ("LOSS_TIMEOUT", "FLIP_TIMEOUT"): _stats["time_limit_exit"] += 1
    elif reason == "TRAIL_SL": _stats["trail_exit"] += 1
    elif reason == "REGIME_FLIP": _stats["regime_block"] += 1

    # Slot baru dilepas setelah statistik & kill switch terupdate
    _release_slot(sym)
    print_inline()

def monitor_positions():
    global _regime_prefer_side
    for sym in list(live_positions.keys()):
        pos = live_positions.get(sym)
        if pos is None or pos.get("_r") or pos.get("_closing"): continue

        px = price_live(sym)
        if px == 0: continue

        side, tp_px, sl_px = pos["side"], pos["tp_price"], pos["sl_price"]
        entry = pos["entry"]
        sl_reason = "TRAIL_SL" if pos.get("trailed") else "SL"

        if side == "LONG":
            if px >= tp_px: live_close(sym, "TP", tp_px); continue
            if px <= sl_px: live_close(sym, sl_reason, sl_px); continue
        else:
            if px <= tp_px: live_close(sym, "TP", tp_px); continue
            if px >= sl_px: live_close(sym, sl_reason, sl_px); continue

        # ── REGIME FLIP EXIT (mode NORMAL) ─────────────────────────────
        if REGIME_FLIP_EXIT_ENABLED and pos.get("mode") != "INVERTED":
            btc_reg_now = _btc_macro.get("regime", "UNKNOWN")
            opp_reg = MarketRegime.REGIME_TRENDING_BEAR if side == "LONG" else MarketRegime.REGIME_TRENDING_BULL
            if btc_reg_now == opp_reg and pos.get("btc_regime_entry") != opp_reg:
                q_pos = pos["qty"]
                gross_est = (px - entry) * q_pos if side == "LONG" else (entry - px) * q_pos
                net_est = gross_est - (entry * q_pos + px * q_pos) * FEE_RATE
                new_side = "SHORT" if side == "LONG" else "LONG"
                if net_est >= 0:
                    _regime_prefer_side = new_side
                    print(f"  🔀 [REGIME FLIP] {sym} {side} PROFIT (~{net_est:+.4f}U) — CUT & cari {new_side} (tetap NORMAL).")
                else:
                    print(f"  🔀 [REGIME FLIP] {sym} {side} MINUS (~{net_est:+.4f}U) — CUT & pindah INVERTED ({new_side}).")
                live_close(sym, "REGIME_FLIP", px)
                continue

        # ── TRAILING BERTAHAP ──────────────────────────────────────────
        if pos.get("trail_stage", 0) < len(TRAIL_STEPS):
            dist = tp_px - entry
            for idx, (trig_pct, lock_pct) in enumerate(TRAIL_STEPS):
                if idx < pos.get("trail_stage", 0): continue
                trigger_px = entry + trig_pct * dist
                reached = (px >= trigger_px) if side == "LONG" else (px <= trigger_px)
                if not reached: break
                pos["sl_price"] = entry + lock_pct * dist
                pos["trail_stage"] = idx + 1
                pos["trailed"] = True
                print(f"  🔒 [TRAILING] {sym} {side} capai {trig_pct*100:.0f}% TP — SL ke {pos['sl_price']:.6g} [tahap {idx + 1}/{len(TRAIL_STEPS)}]")

        # ── LOSS TIME LIMIT & INVERTED FLIP TIMER ──────────────────────
        in_loss = (px < entry) if side == "LONG" else (px > entry)
        now = time.time()

        if INVERTED_FLIP_TIMEOUT_ENABLED and pos.get("mode") == "INVERTED":
            opp_reg_inv = MarketRegime.REGIME_TRENDING_BEAR if side == "LONG" else MarketRegime.REGIME_TRENDING_BULL
            btc_reg_inv = _btc_macro.get("regime", "UNKNOWN")
            if "flip_armed" not in pos:
                pos["flip_armed"] = pos.get("btc_regime_entry") != opp_reg_inv
            if btc_reg_inv == opp_reg_inv:
                if pos["flip_armed"] and pos.get("flip_since") is None:
                    pos["flip_since"] = now
                    print(f"  ⏱️ [INVERTED FLIP] {sym} {side} — timer {INVERTED_FLIP_LOSS_SECONDS/60:.0f} menit mulai.")
            else:
                if pos.get("flip_since") is not None:
                    print(f"  ⏱️ [INVERTED FLIP] {sym} {side} — timer flip dibatalkan.")
                pos["flip_since"] = None
                pos["flip_armed"] = True

        if in_loss:
            if pos.get("loss_since") is None:
                pos["loss_since"] = now
            elif now - pos["loss_since"] >= MAX_LOSS_HOLD_SECONDS:
                live_close(sym, "LOSS_TIMEOUT", px)
                continue

            fs = pos.get("flip_since")
            if fs is not None and now - max(pos["loss_since"], fs) >= INVERTED_FLIP_LOSS_SECONDS:
                live_close(sym, "FLIP_TIMEOUT", px)
                continue
        else:
            pos["loss_since"] = None

# ═══════════════════════════════════════════════════════════════════════════
#  SCANNER
# ═══════════════════════════════════════════════════════════════════════════

def _regime_prefer_allows(direction: str) -> bool:
    global _regime_prefer_side
    pref = _regime_prefer_side
    if pref is None or is_logic_inverted:
        return True
    want_reg = MarketRegime.REGIME_TRENDING_BEAR if pref == "SHORT" else MarketRegime.REGIME_TRENDING_BULL
    if _btc_macro.get("regime", "UNKNOWN") != want_reg:
        _regime_prefer_side = None
        return True
    return direction == pref

def scan_one(sym):
    try:
        if time.time() < _coin_cooldown.get(sym, 0):
            return None

        time.sleep(0.002)
        df = ohlcv(sym, Client.KLINE_INTERVAL_5MINUTE, 100)
        if df is None: return None
        df_ta = run_ta(df.copy())

        last_row = df_ta.iloc[-2]
        px_candle = last_row["close"]
        atr_val   = last_row["atr"]
        vr_val    = last_row.get("vr", 0.0)
        adx_val   = last_row.get("adx", 0.0)

        if px_candle == 0 or np.isnan(atr_val): return None

        if vr_val < MIN_VOLUME_RATIO or adx_val < MIN_ADX_TREND or (atr_val / px_candle) < MIN_ATR_PCT:
            _stats["low_vol_veto"] += 1
            return None

        orig_direction, score, sigs, _, regime, bias = scorer.get_signal(df_ta, sym)
        if orig_direction not in ("LONG", "SHORT"):
            return None

        if not _regime_prefer_allows(orig_direction):
            return None

        if is_logic_inverted and _inverted_forced_side:
            execution_side = _inverted_forced_side
        else:
            execution_side = orig_direction

        if _last_failed_execution_side is not None and execution_side == _last_failed_execution_side:
            m5_val = last_row.get("m5", 0.0)
            trend_aligned = (execution_side == "LONG" and m5_val > 0.001) or (execution_side == "SHORT" and m5_val < -0.001)
            if score < MIN_SCORE + SAME_SIDE_EXTRA_SCORE or adx_val < 25.0 or not trend_aligned:
                _stats["same_side_veto"] += 1
                return None

        px_live = price_live(sym)
        if px_live == 0: return None

        if btc_macro.check_veto(execution_side)[0]:
            _stats["btc_breaker_veto"] += 1
            return None

        if order_book.check_walls(sym, px_live, execution_side)[0]:
            _stats["wall_veto"] += 1
            return None

        if order_book.detect_spoofing(sym, execution_side)[0]:
            _stats["spoof_veto"] += 1
            return None

        risk_profile = DynamicRiskManager.calculate_levels(px_live, execution_side, atr_val)
        return (sym, orig_direction, score, sigs, px_live, atr_val, regime, bias, risk_profile)
    except Exception as e:
        _log_err(f"scan_one_{sym}", e)
        return None

def scan_batch(syms):
    res = []
    fut = {_executor.submit(scan_one, s): s for s in syms[:BATCH_SIZE]}
    for f in as_completed(fut, timeout=5):
        try:
            r = f.result(timeout=1)
            if r: res.append(r)
        except Exception:
            pass
    return res

def top_movers(syms, n=30):
    tk, ss = tickers_all(), set(syms)
    mv = [(s, abs(d["pct"])) for s, d in tk.items() if s in ss]
    return [s for s, _ in sorted(mv, key=lambda x: x[1], reverse=True)[:n]]

def _open_best(res, slots):
    res.sort(key=lambda x: x[2], reverse=True)
    for r in res[:slots]:
        if len(live_positions) >= MAX_POSITIONS: break
        sym, od, sc, sg, px, atr, regime, bias, risk_profile = r
        live_open(od, sc, sg, px, atr, regime, bias, sym, risk_profile)

def print_inline():
    n = _stats["wins"] + _stats["losses"]
    wr = _stats["wins"] / n * 100 if n else 0
    mode_str = "INVERTED" if is_logic_inverted else "NORMAL"
    forced_str = f"({_inverted_forced_side})" if _inverted_forced_side else ""
    failed_str = f"| SameSideLock:{_last_failed_execution_side}" if _last_failed_execution_side else ""
    print(f"        ┌ [PAPER ENGINE v23.12 - MODE: {mode_str}{forced_str}] {n}T WR:{wr:.0f}% W:{_stats['wins']} L:{_stats['losses']} PnL:{_stats['pnl']:+.4f}U {failed_str}")
    print(f"        └ TP:{_stats['tp_exit']} SL:{_stats['hard_sl']} TrailSL:{_stats['trail_exit']} LossTO:{_stats['time_limit_exit']} RegFlip:{_stats['regime_block']} | Weekly:{_weekly_pnl:+.4f}U/${weekly_target_usdt():.2f}U")

def print_full():
    n = _stats["wins"] + _stats["losses"]
    wr = _stats["wins"] / n * 100 if n else 0
    mode_str = "INVERTED" if is_logic_inverted else "NORMAL"
    forced_str = f" [{_inverted_forced_side} ONLY]" if _inverted_forced_side else ""
    now_wita = datetime.now(tz=WITA_TZ).strftime("%H:%M:%S WITA")
    tp_u, sl_u = tp_sl_usdt()

    print(f"\n  {'─'*72}")
    print(f"    🔔 SCALPING DASHBOARD (FULL PAPER | MODE: {mode_str}{forced_str}) [{now_wita}]")
    print(f"    🎯 {n}T selesai WR:{wr:.0f}% W:{_stats['wins']} L:{_stats['losses']}")
    print(f"    💰 Margin:${ORDER_USDT:.2f} | TP:+{tp_u:.2f}U | SL:-{sl_u:.2f}U | LossTimeLimit:{MAX_LOSS_HOLD_SECONDS/60:.0f}m | Trail:{TRAIL_STR}")
    print(f"    PnL Net:{_stats['pnl']:+.5f}U | Weekly:{_weekly_pnl:+.5f}U / Target:${weekly_target_usdt():.2f}U | ATH:{_stats['ath_pnl']:+.5f}U | ATL:{_stats['atl_pnl']:+.5f}U")
    print(f"    🏆 Best Win:{_stats['best']:+.5f}U | 💥 Worst Loss:{_stats['worst']:+.5f}U")
    print(f"    📈 Exit: TP:{_stats['tp_exit']} | SL:{_stats['hard_sl']} | TrailSL:{_stats['trail_exit']} | LossTimeout:{_stats['time_limit_exit']} | RegimeFlip:{_stats['regime_block']} | VolVeto:{_stats['low_vol_veto']} | SameSideVeto:{_stats['same_side_veto']}")

    if trade_log:
        print(f"    {'─'*68}\n    📋 Last 5 Trades (WITA):")
        for t in trade_log[-5:]:
            em = "🟢" if t["pnl"] >= 0 else "🔴"
            mode_lbl = f"[{t['mode']}]"
            print(f"        {em} {t['sym']:<12} {t['side']:<5} {mode_lbl:<10} {t['pnl']:+.5f}U (G:{t['gross']:+.4f}) {t['hold']}s — {t['reason']:<14} | In:{t['in_wita']} Out:{t['out_wita']}")
    print(f"  {'─'*72}")

def t_monitor():
    while True:
        try:
            if live_positions: monitor_positions()
        except Exception as e:
            _log_err("t_monitor", e)
        time.sleep(MONITOR_INT)

def t_slot_filler(syms):
    scan_idx = 0
    n_bat = max(1, math.ceil(len(syms) / BATCH_SIZE))
    while True:
        try:
            slots = MAX_POSITIONS - len(live_positions)
            if slots <= 0 or ks_check()[0] or weekly_target_check()[0]:
                time.sleep(SLOT_FILL_INT); continue

            now = time.time()
            with _lock:
                valid_syms = [s for s in syms if s not in live_positions and now >= _coin_cooldown.get(s, 0)]

            hot = [s for s in _hot_syms if s in valid_syms]
            mv = top_movers(valid_syms, 30)
            bs = scan_idx * BATCH_SIZE
            reg = [s for s in valid_syms[bs:bs+BATCH_SIZE] if s not in mv]
            scan_idx = (scan_idx + 1) % n_bat
            scan_list = list(dict.fromkeys(hot[:5] + mv[:20] + reg[:15]))[:BATCH_SIZE]

            if scan_list:
                res = scan_batch(scan_list)
                if res: _open_best(res, slots)
        except Exception as e:
            _log_err("t_slot_filler", e)
        time.sleep(SLOT_FILL_INT)

def t_rescan(syms):
    while True:
        try:
            _rescan_q.get(timeout=5)
            time.sleep(0.05)
            slots = MAX_POSITIONS - len(live_positions)
            if slots <= 0 or ks_check()[0] or weekly_target_check()[0]: continue

            now = time.time()
            valid_syms = [s for s in syms if s not in live_positions and now >= _coin_cooldown.get(s, 0)]
            hot = [s for s in _hot_syms if s in valid_syms]
            rest = [s for s in valid_syms if s not in hot]
            res = scan_batch((hot + rest)[:30])
            if res: _open_best(res, slots)
        except queue.Empty:
            pass
        except Exception as e:
            _log_err("t_rescan", e)

def t_macro():
    while True:
        try:
            df_btc = ohlcv("BTCUSDT", Client.KLINE_INTERVAL_5MINUTE, 80)
            if df_btc is not None and len(df_btc) >= 55:
                _btc_macro["regime"] = MarketRegime.detect(df_btc)[0]
        except Exception as e:
            _log_err("t_macro", e)
        time.sleep(10)

# ═══════════════════════════════════════════════════════════════════════════
#  WEBSOCKET HANDLERS & WATCHDOG
# ═══════════════════════════════════════════════════════════════════════════

def handle_all_ticker(msg):
    global _ws_last_msg_ts, _ws_ticker_cache, _ws_ticker_ts
    try:
        _ws_last_msg_ts = time.time()
        data = msg.get("data", msg) if isinstance(msg, dict) else msg
        arr = data if isinstance(data, list) else [data]
        cache = {}
        for d in arr:
            if isinstance(d, dict) and d.get("s"):
                cache[d["s"]] = {"pct": float(d.get("P", 0)), "vol": float(d.get("q", 0)), "last": float(d.get("c", 0))}
        if cache:
            _ws_ticker_cache = cache
            _ws_ticker_ts = time.time()
    except Exception as e:
        _log_err("handle_all_ticker", e)

def handle_mark_price(msg):
    global _ws_last_msg_ts
    try:
        _ws_last_msg_ts = time.time()
        data = msg.get("data", msg)
        arr = data if isinstance(data, list) else [data]
        now = time.time()
        for d in arr:
            if isinstance(d, dict) and d.get("s") and d.get("p"):
                _ws_mark_price[d["s"]] = (float(d["p"]), now)
    except Exception as e:
        _log_err("handle_mark_price", e)

def handle_kline_multiplex(msg):
    global _ws_last_msg_ts
    try:
        _ws_last_msg_ts = time.time()
        data = msg.get("data", msg)
        k = data.get("k")
        if k and k.get("x"):
            sym = data.get("s") or k.get("s")
            if sym: _append_kline_from_ws(sym, k)
    except Exception as e:
        _log_err("handle_kline_multiplex", e)

def handle_btc_aggtrade(msg):
    global _ws_last_msg_ts
    try:
        _ws_last_msg_ts = time.time()
        data = msg.get("data", msg)
        if isinstance(data, dict) and data.get("p"):
            ts = float(data.get("T", time.time() * 1000)) / 1000.0
            btc_macro.update_tick(float(data["p"]), ts)
    except Exception as e:
        _log_err("handle_btc_aggtrade", e)

def handle_depth_multiplex(msg):
    global _ws_last_msg_ts
    try:
        _ws_last_msg_ts = time.time()
        data = msg.get("data", msg)
        if isinstance(data, dict) and data.get("s"):
            order_book.update(data["s"], data.get("b", []), data.get("a", []))
    except Exception as e:
        _log_err("handle_depth_multiplex", e)

WS_WATCHDOG_INTERVAL = 5.0
WS_RESTART_COOLDOWN  = 30.0
WS_IGNORE_ERR_AFTER_RESTART = 10.0
_ws_error_flag   = False
_ws_restart_lock = threading.Lock()
_ws_last_restart = 0.0

def _ws_guard(cb):
    def _wrapped(msg):
        global _ws_error_flag
        try:
            if isinstance(msg, dict) and msg.get("e") == "error":
                if time.time() - _ws_last_restart >= WS_IGNORE_ERR_AFTER_RESTART:
                    _ws_error_flag = True
                    _log_err("ws_error", RuntimeError(str(msg.get("m", "websocket error"))), cooldown=30)
                return
        except Exception:
            pass
        cb(msg)
    return _wrapped

class _WSLogWatcher(logging.Handler):
    def emit(self, record):
        global _ws_error_flag
        try:
            msg = record.getMessage()
            if "Read loop has been closed" in msg or "reset the websocket connection" in msg:
                if time.time() - _ws_last_restart >= WS_IGNORE_ERR_AFTER_RESTART:
                    _ws_error_flag = True
                _log_err("ws_error", RuntimeError(msg), cooldown=30)
        except Exception:
            pass

logging.getLogger("binance").addHandler(_WSLogWatcher(level=logging.WARNING))

def _start_all_sockets(syms):
    twm.start_all_mark_price_socket(callback=_ws_guard(handle_mark_price), fast=MARK_PRICE_FAST)
    twm.start_futures_multiplex_socket(callback=_ws_guard(handle_all_ticker), streams=["!ticker@arr"])
    kline_streams = [f"{s.lower()}@kline_5m" for s in syms]
    twm.start_futures_multiplex_socket(callback=_ws_guard(handle_kline_multiplex), streams=kline_streams)
    twm.start_futures_multiplex_socket(callback=_ws_guard(handle_btc_aggtrade), streams=["btcusdt@aggtrade"])
    for i in range(0, len(syms), DEPTH_SOCKET_CHUNK):
        depth_streams = [f"{s.lower()}@depth10" for s in syms[i:i + DEPTH_SOCKET_CHUNK]]
        twm.start_futures_multiplex_socket(callback=_ws_guard(handle_depth_multiplex), streams=depth_streams)
        time.sleep(0.15)

def restart_websockets(syms, reason=""):
    global twm, _ws_error_flag, _ws_last_msg_ts, _ws_last_restart
    with _ws_restart_lock:
        _ws_last_restart = time.time()
        print(f"\n  🔌 [WS RESTART] ({reason}) — menyambung ulang semua stream...")
        try:
            twm.stop()
        except Exception as e:
            _log_err("ws_stop", e)
        time.sleep(2.0)
        twm = _create_twm()
        twm.start()
        _start_all_sockets(syms)
        _ws_error_flag = False
        _ws_last_msg_ts = time.time()
        _ws_last_restart = time.time()

    for s in list(_kline_cache.keys()):
        _bootstrap_klines(s, Client.KLINE_INTERVAL_5MINUTE, 100)
    print("  ✅ [WS RESTART] Websocket tersambung ulang & kline di-sinkron ulang.")

def t_ws_watchdog(syms):
    global _ws_last_msg_ts
    _ws_last_msg_ts = time.time()
    while True:
        time.sleep(WS_WATCHDOG_INTERVAL)
        try:
            now = time.time()
            silent = now - _ws_last_msg_ts
            if (_ws_error_flag or silent > WS_STALE_SEC) and (now - _ws_last_restart) >= WS_RESTART_COOLDOWN:
                reason = "read loop closed" if _ws_error_flag else f"tidak ada pesan {silent:.0f}s"
                restart_websockets(syms, reason)
        except Exception as e:
            _log_err("ws_watchdog", e)

# ═══════════════════════════════════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════════════════════════════════

def run_bot():
    tp_u, sl_u = tp_sl_usdt()
    print("═" * 68)
    print("  💎 BOT SCALPING v23.12 — FULL PAPER TRADING (TIDAK ADA ORDER ASLI)")
    print(f"  Margin ${ORDER_USDT:.2f} x{LEVERAGE} | TP +${tp_u:.2f} | SL -${sl_u:.2f} | Target mingguan ${weekly_target_usdt():.2f}")
    print(f"  Warm-up: {'AKTIF (trade pertama tidak dihitung)' if WARMUP_ENABLED else 'NONAKTIF'}")
    print(f"  Trailing {TRAIL_STR} | Ban {CONSEC_MAX} loss beruntun {CONSEC_PAUSE/3600:.0f} jam")
    print("═" * 68)

    try:
        info = _rest_call("startup_exchange_info", client.futures_exchange_info, retries=0)
    except Exception as e:
        raise RuntimeError(f"Gagal membaca exchangeInfo Binance Futures: {e}")

    valid = set()
    for s in info["symbols"]:
        _precision_cache[s["symbol"]] = int(s["quantityPrecision"])
        if s["status"] == "TRADING":
            valid.add(s["symbol"])
    syms = [s for s in SYMBOLS if s in valid]

    twm.start()
    _start_all_sockets(syms)

    print("  ⏳ Warm-up data kline...")
    for s in syms[:BATCH_SIZE]:
        _bootstrap_klines(s, Client.KLINE_INTERVAL_5MINUTE, 100)
    time.sleep(2.0)

    threading.Thread(target=t_monitor, daemon=True).start()
    threading.Thread(target=t_slot_filler, args=(syms,), daemon=True).start()
    threading.Thread(target=t_rescan, args=(syms,), daemon=True).start()
    threading.Thread(target=t_macro, daemon=True).start()
    threading.Thread(target=t_ws_watchdog, args=(syms,), daemon=True).start()

    _rescan_q.put(1)

    cycle = 0
    last_status_print = 0.0
    while True:
        cycle += 1
        slots = MAX_POSITIONS - len(live_positions)

        wk_target = weekly_target_check()
        k = (False, "") if wk_target[0] else ks_check()

        now_ts = time.time()
        if now_ts - last_status_print >= STATUS_PRINT_INTERVAL:
            last_status_print = now_ts
            mode_str = "INVERTED" if is_logic_inverted else "NORMAL"
            forced_str = f" [{_inverted_forced_side} ONLY]" if _inverted_forced_side else ""
            now_wita = datetime.now(tz=WITA_TZ).strftime("%H:%M:%S")
            guard = f" | Guard:[{_last_failed_execution_side}]" if _last_failed_execution_side else ""
            print(f"\n{'═'*68}")
            print(f"  #{cycle} {now_wita} WITA | BTC_5M:{_btc_macro['regime']} Mode:[{mode_str}{forced_str}]{guard} ActivePos:({len(live_positions)}/{MAX_POSITIONS}) PnL:{_stats['pnl']:+.4f}U | Weekly:{_weekly_pnl:+.4f}U/${weekly_target_usdt():.2f}U")
            if _warmup_phase:
                print("  📝 WARM-UP AKTIF — 1 trade paper yang tidak masuk statistik")
            if _regime_prefer_side and not is_logic_inverted:
                print(f"  🔀 REGIME FLIP — mencari entry {_regime_prefer_side}")

            if wk_target[0]: print(f"  🎯 WEEKLY PAUSED: {wk_target[1]} — Menunggu Senin")
            elif k[0]: print(f"  🚨 KS:{k[1]} — resume {datetime.fromtimestamp(_ks['resume'], tz=WITA_TZ).strftime('%H:%M:%S')} WITA")
            elif slots == 0: print("  ✅ Slots Full — Monitoring Posisi")
            else: print(f"  🔍 Scanning Signal (PAPER | Mode: {mode_str}{forced_str})...")
        if cycle % 30 == 0: print_full()
        time.sleep(SCAN_INTERVAL)

if __name__ == "__main__":
    try:
        run_bot()
    except KeyboardInterrupt:
        print("\n🛑 Bot dihentikan manual.")
        print_full()
    except Exception as e:
        print(f"\n❌ BOT STOPPED: {type(e).__name__}: {e}")
