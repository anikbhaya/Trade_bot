# Alpha Technical Indicator Alert Bot (public data) + Manual Alerts + SR Alerts
# --------------------------------------------------------------------------------
# ✅ NEW (no changes to existing features):
# - /pausealpha    -> pause Alpha alerts on Telegram (Sheets still updates as usual)
# - /continuealpha -> resume Alpha alerts on Telegram
# - /pausesr       -> pause SR trigger alerts on Telegram
# - /continuesr    -> resume SR trigger alerts on Telegram (will flush queued SR triggers)
#
# Notes:
# - Alpha alerts paused: bot will NOT send Alpha Update messages, but will keep computing and updating Google Sheets on changes.
# - SR alerts paused: bot will NOT send SR trigger messages; triggers will be queued and sent when resumed.
# - Manual alerts remain unchanged (no pause requested for them).

import os
import re
import json
import time
import logging
import threading
import math
from pathlib import Path
from dataclasses import dataclass, asdict
from typing import Optional, List, Dict, Tuple

import requests
from dotenv import load_dotenv
import telebot
from telebot import apihelper  # stability tweaks

import gspread
from google.oauth2.service_account import Credentials
from datetime import datetime, timezone, timedelta


#------------------API------------------------
# Add to your bot file or a separate file
from flask import Flask, jsonify
from flask_cors import CORS
import threading

api = Flask(__name__)
CORS(api)

@api.route('/api/alpha')
def get_alpha():
    return jsonify({
        "symbols": {sym: STATE.get(sym, {}) for sym in ALPHA_SYMBOLS},
        "prices": {sym: LAST_PRICE.get(sym) for sym in ALPHA_SYMBOLS},
        "alpha_enabled": ALPHA_ALERTS_ENABLED,
        "sr_enabled": SR_ALERTS_ENABLED,
    })

@api.route('/api/signals')
def get_signals():
    return jsonify([asdict(s) for s in SIGNALS])

@api.route('/api/sr-alerts')  
def get_sr_alerts():
    return jsonify([asdict(a) for a in SR_ALERTS])

@api.route('/api/alerts')
def get_alerts():
    return jsonify([asdict(a) for a in MANUAL_ALERTS])

# Run alongside your bot:
threading.Thread(target=lambda: api.run(host='0.0.0.0', port=5000), daemon=True).start()


# ----------------- env -----------------
load_dotenv()
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_ALPHA_BOT_TOKEN") or os.getenv("TELEGRAM_BOT_TOKEN")
ALLOWED_USER_ID = int(os.getenv("TELEGRAM_ALLOWED_USER_ID", "0"))
USE_TESTNET = os.getenv("BINANCE_USE_TESTNET", "False").lower() == "true"

if not TELEGRAM_BOT_TOKEN:
    raise RuntimeError("Missing TELEGRAM_ALPHA_BOT_TOKEN or TELEGRAM_BOT_TOKEN in .env file")

# ----------------- Google Sheets (Alpha Dashboard + Signals) -----------------
GSHEET_ID = os.getenv("GSHEET_ID", "").strip()
GSHEET_TAB = os.getenv("GSHEET_TAB", "AlphaDashboard").strip()
GSHEET_SIGNALS_TAB = os.getenv("GSHEET_SIGNALS_TAB", "Signals").strip()
GOOGLE_SERVICE_ACCOUNT_JSON = os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON", "service_account.json").strip()

# ----------------- logging -----------------
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("alpha_bot")

# ----------------- endpoints (Binance DNS fallback) -----------------
BINANCE_BASES = [
    "https://api.binance.com",
    "https://api1.binance.com",
    "https://api2.binance.com",
    "https://api3.binance.com",
    "https://data-api.binance.vision",
]
TESTNET_BASE_URL = "https://testnet.binance.vision"


def base_urls() -> List[str]:
    if USE_TESTNET:
        return [TESTNET_BASE_URL]
    return BINANCE_BASES
# ================= FUTURES (USDⓈ-M) PUBLIC DATA =================
FAPI_BASES = [
    "https://fapi.binance.com",
    "https://fapi1.binance.com",
    "https://fapi2.binance.com",
    "https://fapi3.binance.com",
]

def fapi_urls():
    return FAPI_BASES

def fapi_get(path: str, params: Dict, timeout: int = 10):
    last_err = None
    for bu in fapi_urls():
        try:
            url = f"{bu}{path}"
            r = requests.get(url, params=params, timeout=timeout)
            r.raise_for_status()
            return r.json()
        except Exception as e:
            last_err = e
            continue
    raise RuntimeError(f"FAPI request failed {path}: {last_err}")

def fetch_futures_mark_price(symbol: str) -> Optional[float]:
    try:
        j = fapi_get("/fapi/v1/premiumIndex", {"symbol": symbol}, timeout=10)
        return float(j["markPrice"])
    except Exception as e:
        logger.error("Futures mark price error %s: %s", symbol, e)
        return None

def fetch_futures_klines(symbol: str, interval: str, limit: int = 200) -> Optional[List]:
    try:
        j = fapi_get("/fapi/v1/klines", {"symbol": symbol, "interval": interval, "limit": int(limit)}, timeout=10)
        return j
    except Exception as e:
        logger.error("Futures klines error %s %s: %s", symbol, interval, e)
        return None

def fetch_futures_recent_hilo(symbol: str, interval: str = "1m", lookback: int = 2) -> Tuple[Optional[float], Optional[float]]:
    """
    Wick-safe hi/lo using USDⓈ-M Futures klines.
    Returns (low, high) from most recent `lookback` candles.
    """
    try:
        kl = fetch_futures_klines(symbol, interval=interval, limit=int(lookback))
        if not kl:
            return None, None
        lows = [float(k[3]) for k in kl]
        highs = [float(k[2]) for k in kl]
        return min(lows), max(highs)
    except Exception as e:
        logger.error("Futures HILO error %s: %s", symbol, e)
        return None, None


def fetch_futures_funding(symbol: str) -> Optional[float]:
    """
    Returns latest funding rate as a decimal (e.g. 0.0001 = 0.01%).
    """
    try:
        j = fapi_get("/fapi/v1/fundingRate", {"symbol": symbol, "limit": 1}, timeout=10)
        if not j:
            return None
        return float(j[0]["fundingRate"])
    except Exception as e:
        logger.error("Funding error %s: %s", symbol, e)
        return None

def fetch_futures_open_interest(symbol: str) -> Optional[float]:
    try:
        j = fapi_get("/fapi/v1/openInterest", {"symbol": symbol}, timeout=10)
        return float(j["openInterest"])
    except Exception as e:
        logger.error("Open interest error %s: %s", symbol, e)
        return None

def fetch_futures_ls_ratio(symbol: str, period: str = "15m", limit: int = 1) -> Optional[Dict]:
    """
    Global long/short account ratio (public). Returns dict with:
    - longAccount, shortAccount, longShortRatio
    """
    try:
        j = fapi_get("/futures/data/globalLongShortAccountRatio", {"symbol": symbol, "period": period, "limit": int(limit)}, timeout=10)
        if not j:
            return None
        return j[-1]
    except Exception as e:
        logger.error("LS ratio error %s: %s", symbol, e)
        return None


# ----------------- telegram -----------------
bot = telebot.TeleBot(TELEGRAM_BOT_TOKEN, parse_mode="Markdown")

# Telebot stability (does not change bot features)
apihelper.CONNECT_TIMEOUT = 10
apihelper.READ_TIMEOUT = 60
apihelper.RETRY_ON_ERROR = True


def is_authorized(message) -> bool:
    if ALLOWED_USER_ID == 0:
        return True
    if message.from_user.id != ALLOWED_USER_ID:
        bot.reply_to(message, "❌ You are not authorized to use this bot.")
        return False
    return True


def reply_long(chat_id: int, text: str):
    max_len = 3900
    if len(text) <= max_len:
        bot.send_message(chat_id, text)
        return
    for i in range(0, len(text), max_len):
        bot.send_message(chat_id, text[i:i + max_len])


# ----------------- persistence -----------------
ALPHA_FILE = "alpha_symbols.json"
MANUAL_ALERTS_FILE = "manual_alerts.json"
SR_ALERTS_FILE = "sr_alerts.json"

# NEW: pause settings
SETTINGS_FILE = "bot_settings.json"

ALPHA_SYMBOLS = set()


@dataclass
class ManualAlert:
    symbol: str
    price: float
    frequency: str  # "once" or "always"


@dataclass
class SRAlert:
    symbol: str
    timeframe: str  # "4h","1d","1w","1M"
    level_type: str  # "support" or "resistance"
    price: float
    frequency: str  # "once" or "always"


MANUAL_ALERTS: List[ManualAlert] = []
SR_ALERTS: List[SRAlert] = []

# SR confirmation flow per chat
SR_PENDING: Dict[int, Dict] = {}

# NEW: pause flags (Telegram messages only)
ALPHA_ALERTS_ENABLED = True
SR_ALERTS_ENABLED = True

# NEW: queued SR trigger messages while paused
PENDING_SR_MESSAGES: List[str] = []


def load_settings():
    global ALPHA_ALERTS_ENABLED, SR_ALERTS_ENABLED
    p = Path(SETTINGS_FILE)
    if not p.exists():
        return
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        ALPHA_ALERTS_ENABLED = bool(data.get("alpha_alerts_enabled", True))
        SR_ALERTS_ENABLED = bool(data.get("sr_alerts_enabled", True))
    except Exception as e:
        logger.error("Failed to load settings: %s", e)


def save_settings():
    try:
        data = {
            "alpha_alerts_enabled": bool(ALPHA_ALERTS_ENABLED),
            "sr_alerts_enabled": bool(SR_ALERTS_ENABLED),
        }
        Path(SETTINGS_FILE).write_text(json.dumps(data, indent=2), encoding="utf-8")
    except Exception as e:
        logger.error("Failed to save settings: %s", e)


# ----------------- Google Sheets: AlphaDashboard (update on changes) -----------------
_sheets_ready = False
_ws = None
_sheet_row_index: Dict[str, int] = {}
_sheet_last_written: Dict[str, Dict] = {}

ALPHA_SHEET_HEADERS = [
    "last_update_utc",
    "symbol",
    "price",
    "zone",
    "pressure",
    "taker_buy_ratio_15m",
    "cvd_delta",
    "orderbook_imbalance",
    "trend_bias",
    "trend_conf",
    "ema_trend_4h",
    "ema_trend_1d",
    "structure_4h",
    "rsi_zone_1h",
    "rsi_divergence_1h",
    "adx_zone_4h",
    "fib_zone_1d",
    "breakout_4h",
    "breakout_confirm_4h",
    "pullback_zone_4h",
    "atr_ext_4h",
    "atr_4h",
    "atr_1d",
    "volume_spike_15m",
    "risk_flags",
]


def _utc_now_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

def a1_col(col_index_1based: int) -> str:
    """
    Convert 1-based column index to Excel/Sheets column letters:
    1->A, 26->Z, 27->AA, 28->AB ...
    """
    s = ""
    n = int(col_index_1based)
    while n > 0:
        n, r = divmod(n - 1, 26)
        s = chr(65 + r) + s
    return s


def sheets_init() -> bool:
    global _sheets_ready, _ws, _sheet_row_index
    if _sheets_ready:
        return True
    if not GSHEET_ID:
        logger.warning("Sheets disabled: GSHEET_ID not set.")
        return False
    try:
        scopes = ["https://www.googleapis.com/auth/spreadsheets"]
        creds = Credentials.from_service_account_file(GOOGLE_SERVICE_ACCOUNT_JSON, scopes=scopes)
        gc = gspread.authorize(creds)
        sh = gc.open_by_key(GSHEET_ID)
        try:
            _ws = sh.worksheet(GSHEET_TAB)
        except Exception:
            _ws = sh.add_worksheet(title=GSHEET_TAB, rows=2000, cols=len(ALPHA_SHEET_HEADERS) + 5)

        header_row = _ws.row_values(1)
        if header_row != ALPHA_SHEET_HEADERS:
            _ws.update(values=[ALPHA_SHEET_HEADERS], range_name="A1")


        _sheet_row_index.clear()
        all_vals = _ws.get_all_values()
        for i in range(2, len(all_vals) + 1):
            row = all_vals[i - 1]
            if len(row) >= 2:
                sym = row[1].strip().upper()
                if sym:
                    _sheet_row_index[sym] = i

        _sheets_ready = True
        logger.info("Google Sheets ready: %s / %s", GSHEET_ID, GSHEET_TAB)
        return True
    except Exception as e:
        logger.error("Sheets init failed: %s", e)
        _sheets_ready = False
        return False


def _alpha_sheet_payload(symbol: str, price: Optional[float], st: Dict) -> Dict:
    return {
        "last_update_utc": _utc_now_str(),
        "symbol": symbol,
        "price": "" if price is None else round(float(price), 8),

        "zone": st.get("zone") or "WAIT",
        "pressure": st.get("pressure") or "MIXED",
        "taker_buy_ratio_15m": st.get("taker_buy_ratio_15m"),
        "cvd_delta": st.get("cvd_delta"),
        "orderbook_imbalance": st.get("ob_imbalance"),

        "trend_bias": st.get("trend_bias") or "neutral",
        "trend_conf": st.get("trend_conf"),

        "ema_trend_4h": st.get("ema_trend_4h"),
        "ema_trend_1d": st.get("ema_trend_1d"),
        "structure_4h": st.get("structure_4h"),

        "rsi_zone_1h": st.get("rsi_zone_1h"),
        "rsi_divergence_1h": st.get("divergence_1h") or "none",

        "adx_zone_4h": st.get("adx_zone_4h"),
        "fib_zone_1d": st.get("fib_zone_1d") or "none",

        "breakout_4h": st.get("breakout_4h") or "none",
        "breakout_confirm_4h": st.get("breakout_confirm_4h") or "none",

        "pullback_zone_4h": "YES" if st.get("pullback_zone_4h") else "NO",
        "atr_ext_4h": "YES" if st.get("atr_ext_4h") else "NO",
        "atr_4h": st.get("atr_4h"),
        "atr_1d": st.get("atr_1d"),

        "volume_spike_15m": "YES" if st.get("vol_spike_15m") else "NO",
        "risk_flags": st.get("risk_flags") or "none",
    }


def sheets_update_symbol_row(symbol: str, price: Optional[float], st: Dict):
    if not sheets_init():
        return
    payload = _alpha_sheet_payload(symbol, price, st)

    prev = _sheet_last_written.get(symbol)
    if prev:
        a = dict(payload)
        b = dict(prev)
        a.pop("last_update_utc", None)
        b.pop("last_update_utc", None)
        if a == b:
            return

    row = _sheet_row_index.get(symbol)
    row_values = [payload.get(h, "") for h in ALPHA_SHEET_HEADERS]

    try:
        if row is None:
            _ws.append_row(row_values, value_input_option="USER_ENTERED")
            row = len(_ws.get_all_values())
            _sheet_row_index[symbol] = row
        else:
            end_col = a1_col(len(ALPHA_SHEET_HEADERS))
            rng = f"A{row}:{end_col}{row}"
            _ws.update(values=[row_values], range_name=rng)

        _sheet_last_written[symbol] = payload
    except Exception as e:
        logger.error("Sheets update failed for %s: %s", symbol, e)


# ----------------- Signals -----------------
SIGNALS_FILE = os.getenv("SIGNALS_FILE", "signals.json").strip()


@dataclass
class TradeSignal:
    signal_id: str
    symbol: str
    side: str              # "BUY" or "SELL"
    entry_low: float
    entry_high: float
    sl: float
    tp1: float
    tp2: float
    tp3: float
    created_utc: str
    status: str            # "ACTIVE" | "RUNNING" | "COMPLETED" | "INVALID"
    last_update_utc: str
    reason: str

    invalid_reason: str = ""
    
    entry_pending: bool = False
    entry_pending_open_ms: int = 0
    entry_pending_utc: str = ""

    # lifecycle
    entry_hit: bool = False
    entry_price: Optional[float] = None
    entry_hit_utc: str = ""

    # TP/SL tracking
    tp1_hit: bool = False
    tp2_hit: bool = False
    tp3_hit: bool = False
    sl_hit: bool = False

    # P/L tracking based on $100 base with 40/30/30
    base_usd: float = 100.0
    realized_pnl_usd: float = 0.0
    realized_pnl_pct: float = 0.0
    
        # Futures meta
    style: str = ""               # SCALP | INTRADAY | SWING
    risk_pct: float = 0.0         # dynamic 5–8
    risk_usd: float = 0.0         # based on $100 basis
    position_size_usd: float = 0.0  # risk-based sizing (can be != 100)
    mark_price: Optional[float] = None
    funding_rate: Optional[float] = None
    oi: Optional[float] = None
    ls_ratio: Optional[float] = None




SIGNALS: List[TradeSignal] = []


def _load_signals():
    global SIGNALS
    p = Path(SIGNALS_FILE)
    if not p.exists():
        SIGNALS = []
        return
    try:
        raw = json.loads(p.read_text(encoding="utf-8"))
        out = []
        if isinstance(raw, list):
            for x in raw:
                try:
                    out.append(TradeSignal(**x))
                except Exception:
                    continue
        SIGNALS = out
    except Exception as e:
        logger.error("Failed to load %s: %s", SIGNALS_FILE, e)
        SIGNALS = []


def _save_signals():
    try:
        Path(SIGNALS_FILE).write_text(json.dumps([asdict(s) for s in SIGNALS], indent=2), encoding="utf-8")
    except Exception as e:
        logger.error("Failed to save %s: %s", SIGNALS_FILE, e)


def _new_signal_id(symbol: str) -> str:
    return f"{symbol}-{int(time.time())}"


def _fmt(v, d=6):
    try:
        if v is None:
            return "n/a"
        if isinstance(v, (int, float)):
            return f"{float(v):.{d}f}"
        return str(v)
    except Exception:
        return str(v)


# ----------------- Google Sheets: Signals tab -----------------
_signals_ws = None
_signal_row_index: Dict[str, int] = {}
_signal_last_written: Dict[str, Dict] = {}

SIGNALS_HEADERS = [
    "last_update_utc",
    "signal_id",
    "symbol",
    "side",
    "status",
    "entry_low",
    "entry_high",
    "entry_hit",
    "entry_price",
    "entry_hit_utc",
    "sl",
    "tp1",
    "tp2",
    "tp3",
    "tp1_hit",
    "tp2_hit",
    "tp3_hit",
    "sl_hit",
    "realized_pnl_usd",
    "realized_pnl_pct",
    "created_utc",
    "reason",
    "invalid_reason",
    "style",
    "risk_pct",
    "risk_usd",
    "position_size_usd",
    "mark_price",
    "funding_rate",
    "oi",
    "ls_ratio",

]



def signals_sheets_init() -> bool:
    global _signals_ws, _signal_row_index
    if not GSHEET_ID:
        return False
    try:
        scopes = ["https://www.googleapis.com/auth/spreadsheets"]
        creds = Credentials.from_service_account_file(GOOGLE_SERVICE_ACCOUNT_JSON, scopes=scopes)
        gc = gspread.authorize(creds)
        sh = gc.open_by_key(GSHEET_ID)
        try:
            _signals_ws = sh.worksheet(GSHEET_SIGNALS_TAB)
        except Exception:
            _signals_ws = sh.add_worksheet(title=GSHEET_SIGNALS_TAB, rows=4000, cols=len(SIGNALS_HEADERS) + 5)

        header_row = _signals_ws.row_values(1)
        if header_row != SIGNALS_HEADERS:
            _signals_ws.update(values=[SIGNALS_HEADERS], range_name="A1")


        _signal_row_index.clear()
        all_vals = _signals_ws.get_all_values()
        for i in range(2, len(all_vals) + 1):
            row = all_vals[i - 1]
            if len(row) >= 2:
                sid = row[1].strip()
                if sid:
                    _signal_row_index[sid] = i
        return True
    except Exception as e:
        logger.error("Signals sheet init failed: %s", e)
        return False


def _signal_payload(sig: TradeSignal) -> Dict:
    return {
        "last_update_utc": sig.last_update_utc,
        "signal_id": sig.signal_id,
        "symbol": sig.symbol,
        "side": sig.side,
        "status": sig.status,
        "entry_low": sig.entry_low,
        "entry_high": sig.entry_high,
        "entry_hit": "YES" if sig.entry_hit else "NO",
        "entry_price": "" if sig.entry_price is None else sig.entry_price,
        "entry_hit_utc": sig.entry_hit_utc or "",
        "sl": sig.sl,
        "tp1": sig.tp1,
        "tp2": sig.tp2,
        "tp3": sig.tp3,
        "tp1_hit": "YES" if sig.tp1_hit else "NO",
        "tp2_hit": "YES" if sig.tp2_hit else "NO",
        "tp3_hit": "YES" if sig.tp3_hit else "NO",
        "sl_hit": "YES" if sig.sl_hit else "NO",
        "realized_pnl_usd": round(float(sig.realized_pnl_usd), 4),
        "realized_pnl_pct": round(float(sig.realized_pnl_pct), 4),
        "created_utc": sig.created_utc,
        "reason": sig.reason,
        "invalid_reason": sig.invalid_reason,
        "style": sig.style,
        "risk_pct": round(float(sig.risk_pct), 4),
        "risk_usd": round(float(sig.risk_usd), 4),
        "position_size_usd": round(float(sig.position_size_usd), 4),
        "mark_price": "" if sig.mark_price is None else round(float(sig.mark_price), 8),
        "funding_rate": "" if sig.funding_rate is None else round(float(sig.funding_rate), 8),
        "oi": "" if sig.oi is None else round(float(sig.oi), 4),
        "ls_ratio": "" if sig.ls_ratio is None else round(float(sig.ls_ratio), 4),

    }



def signals_sheet_upsert(sig: TradeSignal):
    if not signals_sheets_init():
        return
    payload = _signal_payload(sig)
    prev = _signal_last_written.get(sig.signal_id)
    if prev and prev == payload:
        return
    row = _signal_row_index.get(sig.signal_id)
    row_values = [payload.get(h, "") for h in SIGNALS_HEADERS]
    try:
        if row is None:
            _signals_ws.append_row(row_values, value_input_option="USER_ENTERED")
            row = len(_signals_ws.get_all_values())
            _signal_row_index[sig.signal_id] = row
        else:
            end_col = a1_col(len(SIGNALS_HEADERS))
            rng = f"A{row}:{end_col}{row}"
            _signals_ws.update(values=[row_values], range_name=rng)

        _signal_last_written[sig.signal_id] = payload
    except Exception as e:
        logger.error("Signals sheet upsert failed %s: %s", sig.signal_id, e)


from datetime import datetime, timezone

def _parse_utc_str(s: str) -> Optional[datetime]:
    if not s:
        return None
    try:
        # expects "YYYY-MM-DD HH:MM:SS" (your usual _utc_now_str format)
        return datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    except Exception:
        return None

def _ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)

def fetch_spot_klines_range(symbol: str, interval: str, start_ms: int, end_ms: int, limit: int = 1000) -> List[list]:
    """
    Spot klines in [start_ms, end_ms], paginated.
    Uses /api/v3/klines. Conservative, no websockets.
    """
    out = []
    cur = start_ms
    while True:
        params = {"symbol": symbol, "interval": interval, "startTime": cur, "endTime": end_ms, "limit": limit}
        try:
            # Use your existing base_urls()/BINANCE_BASES pattern
            j = None
            last_err = None
            for bu in base_urls():
                try:
                    url = f"{bu}/api/v3/klines"
                    r = requests.get(url, params=params, timeout=10)
                    r.raise_for_status()
                    j = r.json()
                    break
                except Exception as e:
                    last_err = e
                    continue
            if j is None:
                raise RuntimeError(last_err)
        except Exception as e:
            logger.error("Spot klines range error %s %s: %s", symbol, interval, e)
            break

        if not j:
            break
        out.extend(j)
        last_open = int(j[-1][0])
        if last_open >= end_ms or len(j) < limit:
            break
        cur = last_open + 60_000  # next minute
    return out

def fetch_futures_klines_range(symbol: str, interval: str, start_ms: int, end_ms: int, limit: int = 1000) -> List[list]:
    """
    USDⓈ-M futures klines in [start_ms, end_ms], paginated.
    Uses /fapi/v1/klines.
    """
    out = []
    cur = start_ms
    while True:
        params = {"symbol": symbol, "interval": interval, "startTime": cur, "endTime": end_ms, "limit": limit}
        try:
            j = fapi_get("/fapi/v1/klines", params, timeout=10)
        except Exception as e:
            logger.error("Futures klines range error %s %s: %s", symbol, interval, e)
            break

        if not j:
            break
        out.extend(j)
        last_open = int(j[-1][0])
        if last_open >= end_ms or len(j) < limit:
            break
        cur = last_open + 60_000
    return out

def _touches_entry(sig: 'TradeSignal', lo: float, hi: float) -> bool:
    # entry zone [entry_low, entry_high] intersects candle range [lo, hi]
    return not (hi < sig.entry_low or lo > sig.entry_high)

def _conservative_entry_price(sig: 'TradeSignal') -> float:
    """
    Conservative entry fill approximation inside the zone:
    BUY -> assume worse fill at entry_high
    SELL -> assume worse fill at entry_low
    """
    return float(sig.entry_high) if sig.side == "BUY" else float(sig.entry_low)

# ----------------- PnL booking helpers (shared by worker + catch-up) -----------------
TP_SPLIT = [0.40, 0.30, 0.30]  # requested

def _book_tp(sig: TradeSignal, tp_index: int, entry_price: float):
    tp_price = sig.tp1 if tp_index == 1 else (sig.tp2 if tp_index == 2 else sig.tp3)
    portion = TP_SPLIT[tp_index - 1]
    notional = sig.base_usd * portion

    if sig.side == "BUY":
        pct = (tp_price - entry_price) / entry_price * 100.0
    else:
        pct = (entry_price - tp_price) / entry_price * 100.0

    pnl_usd = notional * (pct / 100.0)
    sig.realized_pnl_usd += pnl_usd
    sig.realized_pnl_pct = (sig.realized_pnl_usd / sig.base_usd) * 100.0

def _book_sl(sig: TradeSignal, entry_price: float):
    done_portion = 0.0
    if sig.tp1_hit: done_portion += TP_SPLIT[0]
    if sig.tp2_hit: done_portion += TP_SPLIT[1]
    if sig.tp3_hit: done_portion += TP_SPLIT[2]
    remaining = max(0.0, 1.0 - done_portion)
    if remaining <= 0:
        return

    notional = sig.base_usd * remaining
    if sig.side == "BUY":
        pct = (sig.sl - entry_price) / entry_price * 100.0
    else:
        pct = (entry_price - sig.sl) / entry_price * 100.0

    pnl_usd = notional * (pct / 100.0)
    sig.realized_pnl_usd += pnl_usd
    sig.realized_pnl_pct = (sig.realized_pnl_usd / sig.base_usd) * 100.0


def catchup_replay_signals(chat_id: Optional[int] = None, lookback_hours_cap: int = 48) -> int:
    """
    Replay missed updates after downtime using 1m candles.
    Conservative ordering: SL checked first in each candle (so SL wins if both touched).
    Returns number of signals that changed.
    """
    now = datetime.now(timezone.utc)
    changed_count = 0

    # don’t spam: we send one combined summary per signal
    for sig in list(SIGNALS):
        if sig.status not in ("ACTIVE", "RUNNING"):
            continue

        is_fut = bool(getattr(sig, "style", ""))  # futures signal if style is set
        last_dt = _parse_utc_str(getattr(sig, "last_update_utc", "") or getattr(sig, "created_utc", ""))
        if last_dt is None:
            last_dt = now

        # cap lookback to avoid huge API weight
        cap_dt = now - timedelta(hours=lookback_hours_cap)
        if last_dt < cap_dt:
            last_dt = cap_dt

        start_ms = _ms(last_dt)
        end_ms = _ms(now)

        # pull 1m candles for the window
        kl = fetch_futures_klines_range(sig.symbol, "1m", start_ms, end_ms) if is_fut else fetch_spot_klines_range(sig.symbol, "1m", start_ms, end_ms)
        if not kl:
            continue

        events = []

        # walk candle-by-candle
        for k in kl:
            # kline format: [openTime, open, high, low, close, vol, ...]
            ts = int(k[0])
            hi = float(k[2])
            lo = float(k[3])
            close = float(k[4])

            # ACTIVE -> RUNNING with entry confirmation (anti-wick)
            if sig.status == "ACTIVE" and (not sig.entry_hit) and _touches_entry(sig, lo, hi):
                # confirmation: require candle CLOSE inside the entry zone
                close_in_zone = (sig.entry_low <= close <= sig.entry_high)
                if close_in_zone:
                    sig.entry_hit = True
                    sig.entry_price = _conservative_entry_price(sig)
                    sig.entry_hit_utc = datetime.fromtimestamp(ts / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                    sig.status = "RUNNING"
                    events.append(f"ENTRY confirmed @ {sig.entry_hit_utc} (fill≈{_fmt(sig.entry_price,8)})")


            # If still ACTIVE and your existing validity function is used in realtime,
            # we skip "market condition invalidation during downtime" here (too expensive).
            # We only replay concrete price-based hits (ENTRY/TP/SL).

            if sig.status != "RUNNING":
                continue

            entry_price = float(sig.entry_price) if sig.entry_price is not None else close

            # --- SL first (conservative) ---
            if not sig.sl_hit:
                sl_hit = False
                if sig.side == "BUY" and lo <= sig.sl:
                    sl_hit = True
                if sig.side == "SELL" and hi >= sig.sl:
                    sl_hit = True

                if sl_hit:
                    sig.sl_hit = True
                    _book_sl(sig, entry_price)

                    # partial completion rule
                    if sig.tp1_hit or sig.tp2_hit or sig.tp3_hit:
                        sig.status = "COMPLETED"
                        if sig.tp2_hit:
                            sig.invalid_reason = "Completed partial (TP2 hit, then trailing SL)"
                        else:
                            sig.invalid_reason = "Completed partial (TP1 hit, then trailing SL)"
                    else:
                        sig.status = "INVALID"
                        sig.invalid_reason = "SL hit"

                    t = datetime.fromtimestamp(ts / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                    events.append(f"SL hit @ {t} → {sig.status}")
                    break  # trade over

            # --- TP checks only if still running ---
            if sig.status != "RUNNING":
                break

            # TP1
            if (not sig.tp1_hit):
                tp1_hit = (sig.side == "BUY" and hi >= sig.tp1) or (sig.side == "SELL" and lo <= sig.tp1)
                if tp1_hit:
                    sig.tp1_hit = True
                    _book_tp(sig, 1, entry_price)
                    old_sl = sig.sl
                    sig.sl = float(entry_price)  # move SL to entry
                    t = datetime.fromtimestamp(ts / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                    events.append(f"TP1 hit @ {t} (SL { _fmt(old_sl,8) }→{ _fmt(sig.sl,8) })")

            # TP2
            if sig.tp1_hit and (not sig.tp2_hit):
                tp2_hit = (sig.side == "BUY" and hi >= sig.tp2) or (sig.side == "SELL" and lo <= sig.tp2)
                if tp2_hit:
                    sig.tp2_hit = True
                    _book_tp(sig, 2, entry_price)
                    old_sl = sig.sl
                    sig.sl = float(sig.tp1)  # move SL to TP1
                    t = datetime.fromtimestamp(ts / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                    events.append(f"TP2 hit @ {t} (SL { _fmt(old_sl,8) }→{ _fmt(sig.sl,8) })")

            # TP3
            if sig.tp2_hit and (not sig.tp3_hit):
                tp3_hit = (sig.side == "BUY" and hi >= sig.tp3) or (sig.side == "SELL" and lo <= sig.tp3)
                if tp3_hit:
                    sig.tp3_hit = True
                    _book_tp(sig, 3, entry_price)
                    old_sl = sig.sl
                    sig.sl = float(sig.tp2)  # move SL to TP2
                    sig.status = "COMPLETED"
                    sig.invalid_reason = "Completed (TP1+TP2+TP3 hit)"
                    t = datetime.fromtimestamp(ts / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                    events.append(f"TP3 hit @ {t} (SL { _fmt(old_sl,8) }→{ _fmt(sig.sl,8) }) → COMPLETED")
                    break

        if events:
            sig.last_update_utc = _utc_now_str()
            try:
                signals_sheet_upsert(sig)
            except Exception:
                pass
            _save_signals()
            changed_count += 1

            if chat_id is not None:
                # one summary message per signal (no spam)
                summary = "🕒 *Catch-up Replay*\n" + f"*{sig.symbol}* ({'FUT' if is_fut else 'SPOT'})\n" + "\n".join([f"• {e}" for e in events])
                summary += "\n\n" + "🧾 *Current State*\n" + format_signal_message(sig, sig.mark_price if getattr(sig, "mark_price", None) is not None else None)
                bot.send_message(chat_id, summary)

    return changed_count


def signals_sheet_delete(signal_id: str):
    if not signals_sheets_init():
        return
    try:
        row = _signal_row_index.get(signal_id)

        # If we don't know the row, try to find it from column B (signal_id)
        if row is None:
            colB = _signals_ws.col_values(2)  # includes header at index 0
            for i, v in enumerate(colB, start=1):
                if v == signal_id:
                    row = i
                    break


        if row is None or row <= 1:
            return  # not found or header

        _signals_ws.delete_rows(row)

        # fix local caches: remove and shift indices > row
        _signal_row_index.pop(signal_id, None)
        _signal_last_written.pop(signal_id, None)

        for sid, r in list(_signal_row_index.items()):
            if r > row:
                _signal_row_index[sid] = r - 1

    except Exception as e:
        logger.error("Signals sheet delete failed %s: %s", signal_id, e)


def _load_json_list(path: str) -> list:
    p = Path(path)
    if not p.exists():
        return []
    try:
        with p.open("r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, list):
            return data
    except Exception as e:
        logger.error("Failed to load %s: %s", path, e)
    return []


def _save_json_list(path: str, data: list):
    try:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        logger.error("Failed to save %s: %s", path, e)


def load_alpha_symbols():
    global ALPHA_SYMBOLS
    data = _load_json_list(ALPHA_FILE)
    ALPHA_SYMBOLS = set(data)


def save_alpha_symbols():
    _save_json_list(ALPHA_FILE, sorted(list(ALPHA_SYMBOLS)))


def load_manual_alerts():
    global MANUAL_ALERTS
    raw = _load_json_list(MANUAL_ALERTS_FILE)
    out = []
    for x in raw:
        try:
            out.append(ManualAlert(symbol=x["symbol"], price=float(x["price"]), frequency=x.get("frequency", "once")))
        except Exception:
            continue
    MANUAL_ALERTS = out


def save_manual_alerts():
    _save_json_list(MANUAL_ALERTS_FILE, [asdict(a) for a in MANUAL_ALERTS])


def load_sr_alerts():
    global SR_ALERTS
    raw = _load_json_list(SR_ALERTS_FILE)
    out = []
    for x in raw:
        try:
            out.append(SRAlert(
                symbol=x["symbol"],
                timeframe=x["timeframe"],
                level_type=x["level_type"],
                price=float(x["price"]),
                frequency=x.get("frequency", "once"),
            ))
        except Exception:
            continue
    SR_ALERTS = out


def save_sr_alerts():
    _save_json_list(SR_ALERTS_FILE, [asdict(a) for a in SR_ALERTS])


# ----------------- market data helpers (with fallback bases) -----------------
def fetch_klines(symbol: str, interval: str, limit: int = 200):
    for bu in base_urls():
        url = f"{bu}/api/v3/klines"
        params = {"symbol": symbol, "interval": interval, "limit": limit}
        try:
            r = requests.get(url, params=params, timeout=10)
            r.raise_for_status()
            data = r.json()
            if not data:
                continue
            opens = [float(k[1]) for k in data]
            highs = [float(k[2]) for k in data]
            lows = [float(k[3]) for k in data]
            closes = [float(k[4]) for k in data]
            vols = [float(k[5]) for k in data]
            return opens, highs, lows, closes, vols
        except Exception as e:
            last_err = e
            continue
    logger.error("Klines error %s %s: %s", symbol, interval, last_err)
    return None


def fetch_price(symbol: str) -> Optional[float]:
    for bu in base_urls():
        url = f"{bu}/api/v3/ticker/price"
        try:
            r = requests.get(url, params={"symbol": symbol}, timeout=10)
            r.raise_for_status()
            return float(r.json()["price"])
        except Exception as e:
            last_err = e
            continue
    logger.error("Price error %s: %s", symbol, last_err)
    return None

def fetch_recent_hilo(symbol: str, interval: str = "1m", lookback: int = 2) -> Tuple[Optional[float], Optional[float]]:
    """
    Wick-safe range detector using Binance public /api/v3/klines.
    Returns (low, high) from the most recent `lookback` candles.
    Uses the same base_urls() fallback logic as fetch_price/fetch_klines.
    """
    last_err = None
    for bu in base_urls():
        url = f"{bu}/api/v3/klines"
        params = {"symbol": symbol, "interval": interval, "limit": int(lookback)}
        try:
            r = requests.get(url, params=params, timeout=10)
            r.raise_for_status()
            data = r.json()
            if not data:
                continue

            lows = [float(k[3]) for k in data]
            highs = [float(k[2]) for k in data]
            return min(lows), max(highs)
        except Exception as e:
            last_err = e
            continue

    logger.error("HILO error %s: %s", symbol, last_err)
    return None, None



def fetch_klines_full(symbol: str, interval: str, limit: int = 200):
    for bu in base_urls():
        url = f"{bu}/api/v3/klines"
        params = {"symbol": symbol, "interval": interval, "limit": limit}
        try:
            r = requests.get(url, params=params, timeout=10)
            r.raise_for_status()
            data = r.json()
            if not data:
                continue
            opens = [float(k[1]) for k in data]
            highs = [float(k[2]) for k in data]
            lows = [float(k[3]) for k in data]
            closes = [float(k[4]) for k in data]
            base_vols = [float(k[5]) for k in data]
            quote_vols = [float(k[7]) for k in data]
            taker_buy_quote = [float(k[10]) for k in data]
            return opens, highs, lows, closes, base_vols, quote_vols, taker_buy_quote
        except Exception as e:
            last_err = e
            continue
    logger.error("Klines(full) error %s %s: %s", symbol, interval, last_err)
    return None


def taker_buy_ratio_from_klines(quote_vols: List[float], taker_buy_quote: List[float], lookback: int = 20) -> Optional[float]:
    if not quote_vols or not taker_buy_quote:
        return None
    n = min(len(quote_vols), len(taker_buy_quote), lookback)
    if n <= 0:
        return None
    q_sum = sum(quote_vols[-n:])
    if q_sum <= 0:
        return None
    tb_sum = sum(taker_buy_quote[-n:])
    return tb_sum / q_sum


def fetch_depth_imbalance(symbol: str, limit: int = 50, levels: int = 20) -> Optional[float]:
    for bu in base_urls():
        url = f"{bu}/api/v3/depth"
        params = {"symbol": symbol, "limit": limit}
        try:
            r = requests.get(url, params=params, timeout=10)
            r.raise_for_status()
            data = r.json()
            bids = data.get("bids", [])
            asks = data.get("asks", [])
            if not bids or not asks:
                continue
            bid_sum = 0.0
            ask_sum = 0.0
            for p, q in bids[:levels]:
                bid_sum += float(p) * float(q)
            for p, q in asks[:levels]:
                ask_sum += float(p) * float(q)
            denom = bid_sum + ask_sum
            if denom <= 0:
                return None
            return (bid_sum - ask_sum) / denom
        except Exception as e:
            last_err = e
            continue
    logger.error("Depth error %s: %s", symbol, last_err)
    return None


def fetch_agg_trades_delta(symbol: str, limit: int = 1000) -> Optional[float]:
    for bu in base_urls():
        url = f"{bu}/api/v3/aggTrades"
        params = {"symbol": symbol, "limit": limit}
        try:
            r = requests.get(url, params=params, timeout=10)
            r.raise_for_status()
            trades = r.json()
            if not trades:
                continue
            delta = 0.0
            for t in trades:
                price = float(t.get("p", 0))
                qty = float(t.get("q", 0))
                quote = price * qty
                is_buyer_maker = bool(t.get("m", False))
                if is_buyer_maker:
                    delta -= quote
                else:
                    delta += quote
            return delta
        except Exception as e:
            last_err = e
            continue
    logger.error("aggTrades error %s: %s", symbol, last_err)
    return None


# ----------------- indicators -----------------
def ema(values, period):
    if len(values) < period:
        return None
    k = 2 / (period + 1)
    ema_val = sum(values[:period]) / period
    for v in values[period:]:
        ema_val = v * k + ema_val * (1 - k)
    return ema_val


def rsi(values, period=14):
    if len(values) <= period:
        return None
    gains, losses = [], []
    for i in range(1, len(values)):
        d = values[i] - values[i - 1]
        if d > 0:
            gains.append(d)
            losses.append(0.0)
        else:
            gains.append(0.0)
            losses.append(-d)
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    rsi_val = 100 - (100 / (1 + rs))
    for i in range(period, len(gains)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
        if avg_loss == 0:
            rsi_val = 100.0
        else:
            rs = avg_gain / avg_loss
            rsi_val = 100 - (100 / (1 + rs))
    return rsi_val


def adx(highs, lows, closes, period=14):
    n = len(closes)
    if n <= period + 1:
        return None
    tr_list, plus_dm_list, minus_dm_list = [], [], []
    for i in range(1, n):
        high = highs[i]
        low = lows[i]
        prev_high = highs[i - 1]
        prev_low = lows[i - 1]
        prev_close = closes[i - 1]
        tr = max(high - low, abs(high - prev_close), abs(low - prev_close))
        plus_dm = high - prev_high if high - prev_high > low - prev_low and high - prev_high > 0 else 0.0
        minus_dm = prev_low - low if prev_low - low > high - prev_high and prev_low - low > 0 else 0.0
        tr_list.append(tr)
        plus_dm_list.append(plus_dm)
        minus_dm_list.append(minus_dm)
    tr14 = sum(tr_list[:period])
    plus14 = sum(plus_dm_list[:period])
    minus14 = sum(minus_dm_list[:period])
    if tr14 == 0:
        return None

    def dx(pdi, mdi):
        return 0.0 if (pdi + mdi) == 0 else 100 * abs(pdi - mdi) / (pdi + mdi)

    pdi = 100 * (plus14 / tr14)
    mdi = 100 * (minus14 / tr14)
    dx_list = [dx(pdi, mdi)]
    for i in range(period, len(tr_list)):
        tr14 = tr14 - (tr14 / period) + tr_list[i]
        plus14 = plus14 - (plus14 / period) + plus_dm_list[i]
        minus14 = minus14 - (minus14 / period) + minus_dm_list[i]
        if tr14 == 0:
            continue
        pdi = 100 * (plus14 / tr14)
        mdi = 100 * (minus14 / tr14)
        dx_list.append(dx(pdi, mdi))
    if not dx_list:
        return None
    adx_val = sum(dx_list[:period]) / period
    for i in range(period, len(dx_list)):
        adx_val = (adx_val * (period - 1) + dx_list[i]) / period
    return adx_val


def detect_candle_pattern(open_price, high, low, close):
    body = abs(close - open_price)
    rng = high - low
    if rng == 0:
        return None
    upper = high - max(open_price, close)
    lower = min(open_price, close) - low
    body_ratio = body / rng
    upper_ratio = upper / rng
    lower_ratio = lower / rng
    if body_ratio < 0.2 and upper_ratio > 0.4 and lower_ratio > 0.4:
        return "Doji"
    if body_ratio < 0.3 and lower_ratio > 0.5:
        return "Hammer" if close > open_price else "Inverted Hammer"
    if body_ratio < 0.3 and upper_ratio > 0.5:
        return "Shooting Star" if close < open_price else "Inverted Shooting Star"
    return None


def atr(highs: List[float], lows: List[float], closes: List[float], period: int = 14) -> Optional[float]:
    n = len(closes)
    if n <= period:
        return None
    trs = []
    for i in range(1, n):
        tr = max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
        trs.append(tr)
    if len(trs) < period:
        return None
    atr_val = sum(trs[:period]) / period
    for tr in trs[period:]:
        atr_val = (atr_val * (period - 1) + tr) / period
    return atr_val


def market_structure_from_pivots(highs: List[float], lows: List[float], window: int = 3, lookback: int = 120) -> str:
    if len(highs) < window * 2 + 5 or len(lows) < window * 2 + 5:
        return "neutral"
    h = highs[-lookback:]
    l = lows[-lookback:]
    piv_hi = []
    piv_lo = []
    for i in range(window, len(h) - window):
        if h[i] == max(h[i - window:i + window + 1]):
            piv_hi.append(h[i])
        if l[i] == min(l[i - window:i + window + 1]):
            piv_lo.append(l[i])
    if len(piv_hi) < 2 or len(piv_lo) < 2:
        return "neutral"
    last_hi, prev_hi = piv_hi[-1], piv_hi[-2]
    last_lo, prev_lo = piv_lo[-1], piv_lo[-2]
    if last_hi > prev_hi and last_lo > prev_lo:
        return "bullish"
    if last_hi < prev_hi and last_lo < prev_lo:
        return "bearish"
    return "neutral"


def compute_trend_score(
    ema_1d: str,
    ema_4h: str,
    structure_4h: str,
    breakout_4h: Optional[str],
    rsi_zone_1h: str,
    adx_zone_4h: str
) -> Tuple[str, int]:
    score = 0
    score += 25 if ema_1d == "bullish" else (-25 if ema_1d == "bearish" else 0)
    score += 15 if ema_4h == "bullish" else (-15 if ema_4h == "bearish" else 0)
    score += 10 if structure_4h == "bullish" else (-10 if structure_4h == "bearish" else 0)
    if breakout_4h == "up":
        score += 15
    elif breakout_4h == "down":
        score -= 15

    if rsi_zone_1h == "overbought":
        score -= 5
    elif rsi_zone_1h == "oversold":
        score += 5

    conf = min(100, max(0, int(abs(score) * 2)))
    if adx_zone_4h == "moderate":
        conf = min(100, conf + 10)
    elif adx_zone_4h == "strong":
        conf = min(100, conf + 20)

    if score >= 20:
        bias = "bullish"
    elif score <= -20:
        bias = "bearish"
    else:
        bias = "neutral"
    return bias, conf


def detect_rsi_divergence(
    closes: List[float],
    rsi_series: List[float],
    window: int = 3,
    lookback: int = 120,
    min_rsi_delta: float = 2.0
) -> Optional[str]:
    if len(closes) < window * 2 + 10 or len(rsi_series) != len(closes):
        return None
    c = closes[-lookback:]
    r = rsi_series[-lookback:]

    piv_lows = []
    piv_highs = []
    for i in range(window, len(c) - window):
        seg = c[i - window:i + window + 1]
        if c[i] == min(seg):
            piv_lows.append((i, c[i], r[i]))
        if c[i] == max(seg):
            piv_highs.append((i, c[i], r[i]))

    if len(piv_lows) >= 2:
        (_, p1, r1), (_, p2, r2) = piv_lows[-2], piv_lows[-1]
        if p2 < p1 and r2 > r1 + min_rsi_delta:
            return "bullish"

    if len(piv_highs) >= 2:
        (_, p1, r1), (_, p2, r2) = piv_highs[-2], piv_highs[-1]
        if p2 > p1 and r2 < r1 - min_rsi_delta:
            return "bearish"

    return None


def recent_swing_high_low(highs: List[float], lows: List[float], lookback: int = 140, window: int = 3):
    if len(highs) < window * 2 + 1 or len(lows) < window * 2 + 1:
        return None, None
    h = highs[-lookback:]
    l = lows[-lookback:]
    swing_high = None
    swing_low = None
    for i in range(window, len(h) - window):
        if h[i] == max(h[i - window:i + window + 1]):
            swing_high = h[i]
        if l[i] == min(l[i - window:i + window + 1]):
            swing_low = l[i]
    return swing_high, swing_low


# ----------------- alpha state -----------------
STATE = {}
LAST_PRICE = {}


def _coin_to_symbol(coin: str) -> str:
    c = coin.strip().upper()
    return c if c.endswith("USDT") else f"{c}USDT"


# ----------------- SR detection + SR alert logic -----------------
def pivots(series: List[float], window: int = 2) -> Tuple[List[float], List[float]]:
    lows, highs = [], []
    n = len(series)
    for i in range(window, n - window):
        seg = series[i - window:i + window + 1]
        if series[i] == min(seg):
            lows.append(series[i])
        if series[i] == max(seg):
            highs.append(series[i])
    return lows, highs


def cluster_levels(vals: List[float], rel_tol: float = 0.002) -> List[float]:
    if not vals:
        return []
    vals = sorted(vals)
    clusters = [[vals[0]]]
    for v in vals[1:]:
        if abs(v - clusters[-1][-1]) / clusters[-1][-1] <= rel_tol:
            clusters[-1].append(v)
        else:
            clusters.append([v])
    return [sum(c) / len(c) for c in clusters]


def closest_sr(symbol: str, interval: str):
    k = fetch_klines(symbol, interval, limit=300 if interval in ("1w", "1M") else 200)
    if not k:
        return None, None
    o, h, l, c, v = k
    price = c[-1]

    pivot_lows, _ = pivots(l, window=2)
    _, pivot_highs = pivots(h, window=2)

    s_levels = cluster_levels(pivot_lows)
    r_levels = cluster_levels(pivot_highs)

    support = max([x for x in s_levels if x < price], default=None)
    resistance = min([x for x in r_levels if x > price], default=None)
    return support, resistance


def sr_command_response(symbol: str) -> Tuple[str, List[SRAlert]]:
    levels: List[SRAlert] = []
    lines = [f"📌 *SR Levels* for *{symbol}* (closest):"]
    current_price = fetch_price(symbol)
    if current_price is not None:
        lines.append(f"Current price: `{current_price}`")
    for tf in ["4h", "1d", "1w", "1M"]:
        s, r = closest_sr(symbol, tf)
        if s is None and r is None:
            lines.append(f"\n*{tf}*: (not enough data)")
            continue
        lines.append(f"\n*{tf}*:")
        if s is not None:
            lines.append(f"  • Support: `{s:.6f}`")
            levels.append(SRAlert(symbol=symbol, timeframe=tf, level_type="support", price=float(s), frequency="once"))
        else:
            lines.append("  • Support: `None`")
        if r is not None:
            lines.append(f"  • Resistance: `{r:.6f}`")
            levels.append(SRAlert(symbol=symbol, timeframe=tf, level_type="resistance", price=float(r), frequency="once"))
        else:
            lines.append("  • Resistance: `None`")

    lines.append("\nReply *yes* to set these SR alerts (once), or *yes a* to set as always.")
    return "\n".join(lines), levels


def check_sr_alerts(chat_id: int, prices: Dict[str, float], tol=0.0008):
    """
    ✅ Updated:
    - If SR alerts are paused, do not send messages now.
    - Queue SR trigger messages and flush on /continuesr.
    - One-time SR alerts are still consumed when triggered (same semantics as before),
      but you won't miss them because they get queued.
    """
    global SR_ALERTS, PENDING_SR_MESSAGES
    fired_once_idx = []
    for idx, a in enumerate(SR_ALERTS):
        cur = prices.get(a.symbol)
        if cur is None:
            continue
        prev = LAST_PRICE.get(a.symbol)
        target = a.price
        touched = abs(cur - target) / target <= tol
        crossed = False
        if prev is not None:
            crossed = (prev < target <= cur) or (prev > target >= cur)
        if touched or crossed:
            kind = "ALWAYS" if a.frequency == "always" else "ONCE"
            msg = (
                f"🧭 *SR Alert Triggered* ({kind})\n"
                f"• Symbol: *{a.symbol}*\n"
                f"• Timeframe: *{a.timeframe}*\n"
                f"• Level: *{a.level_type.upper()}*\n"
                f"• Target: `{target}`\n"
                f"• Price: `{cur}`"
            )

            if SR_ALERTS_ENABLED:
                bot.send_message(chat_id, msg)
            else:
                PENDING_SR_MESSAGES.append(msg)

            if a.frequency == "once":
                fired_once_idx.append(idx)

    if fired_once_idx:
        for i in sorted(fired_once_idx, reverse=True):
            SR_ALERTS.pop(i)
        save_sr_alerts()


# ----------------- manual alert logic -----------------
def parse_manual_alert(text: str) -> Optional[ManualAlert]:
    t = text.strip()
    if not t.lower().startswith("alert"):
        return None
    rest = t[5:].strip()

    freq = "once"
    if re.search(r"\s+a\s*$", rest, flags=re.IGNORECASE):
        freq = "always"
        rest = re.sub(r"\s+a\s*$", "", rest, flags=re.IGNORECASE).strip()

    parts = rest.split()
    if len(parts) == 2 and re.fullmatch(r"[A-Za-z]{2,15}", parts[0]) and re.fullmatch(r"\d+(\.\d+)?", parts[1]):
        rest = parts[0] + parts[1]

    m = re.fullmatch(r"([A-Za-z]{2,15})(\d+(\.\d+)?)", rest)
    if not m:
        return None
    symbol = _coin_to_symbol(m.group(1))
    price = float(m.group(2))
    return ManualAlert(symbol=symbol, price=price, frequency=freq)


def check_manual_alerts(chat_id: int, prices: Dict[str, float], tol=0.0008):
    global MANUAL_ALERTS
    fired_once_idx = []
    for idx, a in enumerate(MANUAL_ALERTS):
        cur = prices.get(a.symbol)
        if cur is None:
            continue
        prev = LAST_PRICE.get(a.symbol)
        target = a.price

        touched = abs(cur - target) / target <= tol
        crossed = False
        if prev is not None:
            crossed = (prev < target <= cur) or (prev > target >= cur)

        if touched or crossed:
            kind = "ALWAYS" if a.frequency == "always" else "ONCE"
            msg = (
                f"🔔 *Manual Alert Triggered* ({kind})\n"
                f"• Symbol: *{a.symbol}*\n"
                f"• Target: `{target}`\n"
                f"• Price: `{cur}`\n"
                f"• Type: Price reaches"
            )
            bot.send_message(chat_id, msg)
            if a.frequency == "once":
                fired_once_idx.append(idx)

    if fired_once_idx:
        for i in sorted(fired_once_idx, reverse=True):
            MANUAL_ALERTS.pop(i)
        save_manual_alerts()

def _closes_from_klines(kl: List) -> List[float]:
    return [float(k[4]) for k in kl]

def _highs_from_klines(kl: List) -> List[float]:
    return [float(k[2]) for k in kl]

def _lows_from_klines(kl: List) -> List[float]:
    return [float(k[3]) for k in kl]

def _vols_from_klines(kl: List) -> List[float]:
    return [float(k[5]) for k in kl]

def ema(values: List[float], period: int) -> Optional[float]:
    if len(values) < period + 2:
        return None
    k = 2 / (period + 1)
    e = values[0]
    for v in values[1:]:
        e = v * k + e * (1 - k)
    return e

def rsi(values: List[float], period: int = 14) -> Optional[float]:
    if len(values) < period + 2:
        return None
    gains = 0.0
    losses = 0.0
    for i in range(1, period + 1):
        d = values[i] - values[i - 1]
        if d >= 0:
            gains += d
        else:
            losses -= d
    avg_gain = gains / period
    avg_loss = losses / period
    for i in range(period + 1, len(values)):
        d = values[i] - values[i - 1]
        g = max(d, 0.0)
        l = max(-d, 0.0)
        avg_gain = (avg_gain * (period - 1) + g) / period
        avg_loss = (avg_loss * (period - 1) + l) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))

def atr(highs: List[float], lows: List[float], closes: List[float], period: int = 14) -> Optional[float]:
    if len(closes) < period + 2:
        return None
    trs = []
    for i in range(1, len(closes)):
        tr = max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
        trs.append(tr)
    if len(trs) < period:
        return None
    a = sum(trs[:period]) / period
    for tr in trs[period:]:
        a = (a * (period - 1) + tr) / period
    return a

def vwap(kl: List) -> Optional[float]:
    """
    Simple VWAP over provided klines (typical price * volume / volume).
    """
    if not kl:
        return None
    pv = 0.0
    vv = 0.0
    for k in kl:
        h = float(k[2]); l = float(k[3]); c = float(k[4]); vol = float(k[5])
        tp = (h + l + c) / 3.0
        pv += tp * vol
        vv += vol
    if vv == 0:
        return None
    return pv / vv

# ----------------- SIGNALS (unchanged) -----------------
def build_trade_signal(symbol: str, price: float, st: Dict) -> Optional['TradeSignal']:
    """
    Consistent TP ladder:
      TP1 = 1R, TP2 = 2R, TP3 = 3R from entry (risk = |entry - SL|)
    SL "liquidity hunt safe":
      SL uses structure + buffer = max(0.6*ATR4, 0.25% of price)
    """
    s4, r4 = closest_sr(symbol, "4h")
    s1, r1 = closest_sr(symbol, "1d")
    support = s4 if s4 is not None else s1
    resist = r4 if r4 is not None else r1

    pressure = st.get("pressure") or "MIXED"
    zone = st.get("zone") or "WAIT"
    bias = st.get("trend_bias") or "neutral"
    rsi_zone = st.get("rsi_zone_1h") or "neutral"
    div = st.get("divergence_1h")
    atr4 = st.get("atr_4h")
    atr_ext = bool(st.get("atr_ext_4h"))

    if atr4 is None or atr4 == 0:
        return None

    # SL buffer: max(0.6*ATR4, 0.25% of current price)
    sl_buffer = max(0.6 * float(atr4), 0.0025 * float(price))

    now = _utc_now_str()

    # ---------------- BUY setup ----------------
    buy_ok = (
        zone == "SUPPORT-BUY"
        and pressure == "BUYING"
        and bias != "bearish"
        and rsi_zone != "overbought"
        and not atr_ext
    )

    if buy_ok and support is not None:
        entry_low = support * (1 - 0.003)
        entry_high = support * (1 + 0.003)

        # SL below support with buffer (hunt-safe)
        sl = (support - sl_buffer)

        # risk measured from a conservative entry reference (mid of entry zone)
        entry_ref = (entry_low + entry_high) / 2.0
        risk = entry_ref - sl
        if risk <= 0:
            return None

        tp1 = entry_ref + 1.0 * risk
        tp2 = entry_ref + 2.0 * risk
        tp3 = entry_ref + 3.0 * risk

        # Optional: if you want to cap TP3 near resistance, do it gently (never break ordering)
        if resist is not None:
            # cap only if resistance is BELOW TP3 (to avoid unrealistic TP3)
            if resist < tp3:
                tp3 = max(tp2 + 0.25 * risk, resist)

        # enforce ordering safety
        tp1 = max(tp1, entry_high + 0.25 * risk)
        tp2 = max(tp2, tp1 + 0.50 * risk)
        tp3 = max(tp3, tp2 + 0.50 * risk)

        reason = f"Zone={zone}, Pressure={pressure}, Bias={bias}, RSI={rsi_zone}, ATRext={'NO' if not atr_ext else 'YES'}, RR=1/2/3"
        return TradeSignal(
            signal_id=_new_signal_id(symbol),
            symbol=symbol,
            side="BUY",
            entry_low=float(entry_low),
            entry_high=float(entry_high),
            sl=float(sl),
            tp1=float(tp1),
            tp2=float(tp2),
            tp3=float(tp3),
            created_utc=now,
            status="ACTIVE",
            last_update_utc=now,
            reason=reason,
        )

    # ---------------- SELL setup ----------------
    sell_ok = (
        zone == "RESIST-SELL"
        or pressure == "SELLING"
        or div == "bearish"
        or bias == "bearish"
    )

    if sell_ok and resist is not None:
        entry_low = resist * (1 - 0.003)
        entry_high = resist * (1 + 0.003)

        # SL above resistance with buffer
        sl = (resist + sl_buffer)

        entry_ref = (entry_low + entry_high) / 2.0
        risk = sl - entry_ref
        if risk <= 0:
            return None

        tp1 = entry_ref - 1.0 * risk
        tp2 = entry_ref - 2.0 * risk
        tp3 = entry_ref - 3.0 * risk

        if support is not None:
            # cap only if support is ABOVE TP3 (to avoid unrealistic TP3)
            if support > tp3:
                tp3 = min(tp2 - 0.25 * risk, support)

        # enforce ordering safety for sells: tp1 > tp2 > tp3
        tp1 = min(tp1, entry_low - 0.25 * risk)
        tp2 = min(tp2, tp1 - 0.50 * risk)
        tp3 = min(tp3, tp2 - 0.50 * risk)

        reason = f"Zone={zone}, Pressure={pressure}, Bias={bias}, Div={div or 'none'}, RR=1/2/3"
        return TradeSignal(
            signal_id=_new_signal_id(symbol),
            symbol=symbol,
            side="SELL",
            entry_low=float(entry_low),
            entry_high=float(entry_high),
            sl=float(sl),
            tp1=float(tp1),
            tp2=float(tp2),
            tp3=float(tp3),
            created_utc=now,
            status="ACTIVE",
            last_update_utc=now,
            reason=reason,
        )

    return None

STYLE_CONFIG = {
    "SCALP":   {"entry_tf": "5m",  "trend_tf": "15m", "lookback": 150},
    "INTRADAY":{"entry_tf": "15m", "trend_tf": "1h",  "lookback": 200},
    "SWING":   {"entry_tf": "4h",  "trend_tf": "1d",  "lookback": 200},
}

def _risk_pct_from_quality(score: float) -> float:
    """
    score in [0..1] => risk pct in [5..8]
    """
    score = max(0.0, min(1.0, score))
    return 5.0 + 3.0 * score

def _quality_score(trend_ok: bool, funding_ok: bool, oi_ok: bool, ls_ok: bool) -> float:
    """
    Very simple quality scoring (0..1).
    """
    pts = 0
    pts += 1 if trend_ok else 0
    pts += 1 if funding_ok else 0
    pts += 1 if oi_ok else 0
    pts += 1 if ls_ok else 0
    return pts / 4.0

def build_futures_signals(symbol: str) -> List['TradeSignal']:
    """
    Generates up to 3 futures setups per symbol:
    SCALP + INTRADAY + SWING, if they qualify.
    Uses USDⓈ-M perp public endpoints only.
    Risk: dynamic 5–8% of $100 basis.
    Sizing: risk-based (position_size_usd can differ from 100).
    """
    out: List[TradeSignal] = []

    mp = fetch_futures_mark_price(symbol)
    if mp is None:
        return out

    funding = fetch_futures_funding(symbol)  # decimal
    oi = fetch_futures_open_interest(symbol)
    ls = fetch_futures_ls_ratio(symbol, period="15m", limit=1)
    ls_ratio = float(ls["longShortRatio"]) if ls and "longShortRatio" in ls else None

    for style, cfg in STYLE_CONFIG.items():
        entry_tf = cfg["entry_tf"]
        trend_tf = cfg["trend_tf"]
        lb = cfg["lookback"]

        kl_entry = fetch_futures_klines(symbol, entry_tf, limit=lb)
        kl_trend = fetch_futures_klines(symbol, trend_tf, limit=lb)
        if not kl_entry or not kl_trend:
            continue

        closes_e = _closes_from_klines(kl_entry)
        highs_e = _highs_from_klines(kl_entry)
        lows_e  = _lows_from_klines(kl_entry)

        closes_t = _closes_from_klines(kl_trend)
        highs_t = _highs_from_klines(kl_trend)
        lows_t  = _lows_from_klines(kl_trend)

        adx_t = adx(highs_t[-200:], lows_t[-200:], closes_t[-200:], 14)
        adx_str = _fmt(adx_t, 2) if adx_t is not None else "NA"



        # Trend filter (EMA stack)
        ema_fast = ema(closes_t[-120:], 20) if len(closes_t) >= 50 else None
        ema_slow = ema(closes_t[-200:], 50) if len(closes_t) >= 80 else None
        if ema_fast is None or ema_slow is None:
            continue

        rsi_e = rsi(closes_e[-200:], 14)
        atr_e = atr(highs_e[-200:], lows_e[-200:], closes_e[-200:], 14)
        if rsi_e is None or atr_e is None or atr_e == 0:
            continue

        # VWAP (entry timeframe)
        vw = vwap(kl_entry[-100:])

        # Simple side suggestion:
        bullish_trend = ema_fast > ema_slow
        bearish_trend = ema_fast < ema_slow
        adx_val = adx(highs_t[-200:], lows_t[-200:], closes_t[-200:], 14)
        if adx_val is None:
            continue

        adx_min = 18 if style == "SCALP" else 20   # tune if needed
        if adx_val < adx_min:
            continue

        # Futures filters
        # Funding filter: avoid crowded direction at extremes (tunable)
        funding_ok_long = (funding is None) or (funding <= 0.0005)   # <= 0.05%
        funding_ok_short = (funding is None) or (funding >= -0.0005) # >= -0.05%

        # OI filter (basic): if we can’t measure delta, don’t block; if available, require oi present
        oi_ok = (oi is None) or (oi > 0)

        # LS ratio filter: avoid extreme crowding
        ls_ok_long = (ls_ratio is None) or (ls_ratio < 1.8)
        ls_ok_short = (ls_ratio is None) or (ls_ratio > 0.55)

        # Entry model: “pullback to VWAP/EMA area” (safer than instant touch)
        # Define entry zone around VWAP if available, else around last close
        anchor = vw if vw is not None else closes_e[-1]
        entry_low = anchor * (1 - 0.0015)
        entry_high = anchor * (1 + 0.0015)

        # Structure SL: behind recent swing
        recent_low = min(lows_e[-30:])
        recent_high = max(highs_e[-30:])

        # SL buffer: futures grade = max(1.0*ATR, 0.35% price)
        sl_buffer = max(1.0 * float(atr_e), 0.0035 * float(mp))

        now = _utc_now_str()

        # LONG candidate
        if bullish_trend and funding_ok_long and oi_ok and ls_ok_long and rsi_e < 70:
            trend_ok = True
            q = _quality_score(trend_ok, funding_ok_long, oi_ok, ls_ok_long)
            risk_pct = _risk_pct_from_quality(q)  # 5..8
            risk_usd = 100.0 * (risk_pct / 100.0)

            sl = min(recent_low, entry_low) - sl_buffer

            entry_ref = float(mp)  # futures uses mark price
            risk_per_unit = entry_ref - sl
            if risk_per_unit <= 0:
                continue

            sl_pct = risk_per_unit / entry_ref
            # risk-based size
            pos_size_usd = risk_usd / sl_pct

            tp1 = entry_ref + 1.0 * risk_per_unit
            tp2 = entry_ref + 2.0 * risk_per_unit
            tp3 = entry_ref + 3.0 * risk_per_unit

            reason = f"FUTURES {style} SHORT | EMA20<EMA50 | ADX14={adx_str} | RSI={_fmt(rsi_e,2)} | VWAP={'YES' if vw else 'NO'} | funding={funding} | ls={ls_ratio} | risk={_fmt(risk_pct,2)}%"

            out.append(TradeSignal(
                signal_id=_new_signal_id(symbol),
                symbol=symbol,
                side="BUY",
                entry_low=float(entry_low),
                entry_high=float(entry_high),
                sl=float(sl),
                tp1=float(tp1),
                tp2=float(tp2),
                tp3=float(tp3),
                created_utc=now,
                status="ACTIVE",
                last_update_utc=now,
                reason=reason,
                style=style,
                risk_pct=float(risk_pct),
                risk_usd=float(risk_usd),
                position_size_usd=float(pos_size_usd),
                mark_price=float(mp),
                funding_rate=None if funding is None else float(funding),
                oi=None if oi is None else float(oi),
                ls_ratio=None if ls_ratio is None else float(ls_ratio),
            ))
            continue

        # SHORT candidate
        if bearish_trend and funding_ok_short and oi_ok and ls_ok_short and rsi_e > 30:
            trend_ok = True
            q = _quality_score(trend_ok, funding_ok_short, oi_ok, ls_ok_short)
            risk_pct = _risk_pct_from_quality(q)  # 5..8
            risk_usd = 100.0 * (risk_pct / 100.0)

            sl = max(recent_high, entry_high) + sl_buffer

            entry_ref = float(mp)
            risk_per_unit = sl - entry_ref
            if risk_per_unit <= 0:
                continue

            sl_pct = risk_per_unit / entry_ref
            pos_size_usd = risk_usd / sl_pct

            tp1 = entry_ref - 1.0 * risk_per_unit
            tp2 = entry_ref - 2.0 * risk_per_unit
            tp3 = entry_ref - 3.0 * risk_per_unit

            reason = f"FUTURES {style} SHORT | EMA20<EMA50 | RSI={_fmt(rsi_e,2)} | VWAP={'YES' if vw else 'NO'} | funding={funding} | ls={ls_ratio} | risk={_fmt(risk_pct,2)}%"

            out.append(TradeSignal(
                signal_id=_new_signal_id(symbol),
                symbol=symbol,
                side="SELL",
                entry_low=float(entry_low),
                entry_high=float(entry_high),
                sl=float(sl),
                tp1=float(tp1),
                tp2=float(tp2),
                tp3=float(tp3),
                created_utc=now,
                status="ACTIVE",
                last_update_utc=now,
                reason=reason,
                style=style,
                risk_pct=float(risk_pct),
                risk_usd=float(risk_usd),
                position_size_usd=float(pos_size_usd),
                mark_price=float(mp),
                funding_rate=None if funding is None else float(funding),
                oi=None if oi is None else float(oi),
                ls_ratio=None if ls_ratio is None else float(ls_ratio),
            ))
            continue

    return out


def is_signal_still_valid(sig: 'TradeSignal', price: float, st: Dict) -> Tuple[bool, str, bool]:
    """
    Returns: (valid, invalid_reason, entry_hit)
    - ACTIVE: checks if still valid for entry
    - RUNNING: checks if still valid to remain open (market flip invalidation, etc.)
    """
    zone = st.get("zone") or "WAIT"
    pressure = st.get("pressure") or "MIXED"
    bias = st.get("trend_bias") or "neutral"
    rsi_zone = st.get("rsi_zone_1h") or "neutral"
    atr_ext = bool(st.get("atr_ext_4h"))

    entry_hit = (sig.entry_low <= price <= sig.entry_high)

    # If already running, we don't care about "entry validity" the same way,
    # but we DO want to invalidate if market flips strongly against the setup.
    if sig.status == "RUNNING":
        if sig.side == "BUY":
            if bias == "bearish" and pressure == "SELLING":
                return False, "Market flipped bearish (bias+pressure)", entry_hit
            if atr_ext and rsi_zone == "overbought":
                return False, "Overextended + overbought (risk)", entry_hit
        elif sig.side == "SELL":
            if bias == "bullish" and pressure == "BUYING":
                return False, "Market flipped bullish (bias+pressure)", entry_hit
        return True, "", entry_hit

    # ACTIVE entry validity rules
    if sig.side == "BUY":
        if bias == "bearish":
            return False, "Trend bias turned bearish", entry_hit
        if pressure == "SELLING":
            return False, "Pressure turned SELLING", entry_hit
        if zone not in ("SUPPORT-BUY", "WAIT", "SUPPORT-WEAK"):
            return False, f"Zone changed to {zone}", entry_hit
        if rsi_zone == "overbought":
            return False, "RSI became overbought", entry_hit
        if atr_ext:
            return False, "ATR extension became YES", entry_hit
        return True, "", entry_hit

    if sig.side == "SELL":
        # Keep your sell-side invalidation conservative
        if bias == "bullish" and pressure == "BUYING" and zone == "SUPPORT-BUY":
            return False, "Market flipped bullish at support", entry_hit
        return True, "", entry_hit

    return False, "Unknown side", entry_hit



def format_signal_message(sig: 'TradeSignal', price: Optional[float] = None) -> str:
    # Detect if this is FUTURES signal (style filled OR futures metrics present)
    is_futures = bool(sig.style) or (sig.mark_price is not None) or (sig.position_size_usd and sig.position_size_usd > 0)

    # Prefer mark price for futures display if available
    disp_price = sig.mark_price if (is_futures and sig.mark_price is not None) else price

    ptxt = f"`{_fmt(disp_price, 8)}`" if disp_price is not None else "`n/a`"
    entry_ptxt = "`n/a`" if sig.entry_price is None else f"`{_fmt(sig.entry_price, 8)}`"

    header_tag = "FUTURES" if is_futures else "SPOT"
    style_tag = f" | *{sig.style}*" if (is_futures and sig.style) else ""

    lines = [
        f"🎯 *{header_tag} {sig.side} SETUP* — *{sig.symbol}*{style_tag}",
        f"Status: *{sig.status}*",
        f"Price: {ptxt}",
        "",
        f"Entry Zone: `{_fmt(sig.entry_low, 8)}` – `{_fmt(sig.entry_high, 8)}`",
        f"Entry Hit: *{'YES' if sig.entry_hit else 'NO'}* | Entry Price: {entry_ptxt}",
    ]
    if sig.entry_hit_utc:
        lines.append(f"Entry Hit UTC: `{sig.entry_hit_utc}`")

    # Futures sizing + risk block
    if is_futures:
        # risk details
        if sig.risk_pct and sig.risk_pct > 0:
            lines.append(f"Risk: `{_fmt(sig.risk_pct, 2)}`%  | Risk USD (basis $100): `${_fmt(sig.risk_usd, 4)}`")
        if sig.position_size_usd and sig.position_size_usd > 0:
            lines.append(f"Suggested Position Size: `${_fmt(sig.position_size_usd, 2)}` (1x notional)")
        # futures context
        if sig.funding_rate is not None:
            lines.append(f"Funding: `{_fmt(sig.funding_rate * 100, 4)}`%")
        if sig.oi is not None:
            lines.append(f"Open Interest: `{_fmt(sig.oi, 4)}`")
        if sig.ls_ratio is not None:
            lines.append(f"Long/Short Ratio: `{_fmt(sig.ls_ratio, 4)}`")

    lines += [
        "",
        f"Stop: `{_fmt(sig.sl, 8)}` | SL Hit: *{'YES' if sig.sl_hit else 'NO'}*",
        "Take Profits:",
        f"• TP1: `{_fmt(sig.tp1, 8)}` | Hit: *{'YES' if sig.tp1_hit else 'NO'}*",
        f"• TP2: `{_fmt(sig.tp2, 8)}` | Hit: *{'YES' if sig.tp2_hit else 'NO'}*",
        f"• TP3: `{_fmt(sig.tp3, 8)}` | Hit: *{'YES' if sig.tp3_hit else 'NO'}*",
        "",
        f"Realized P/L (base $100): `${_fmt(sig.realized_pnl_usd, 4)}`  | `{_fmt(sig.realized_pnl_pct, 4)}`%",
        f"Created (UTC): `{sig.created_utc}`",
        f"Last update (UTC): `{sig.last_update_utc}`",
        f"Reason: `{sig.reason}`",
    ]
    if sig.invalid_reason:
        lines.append(f"Note: `{sig.invalid_reason}`")

    return "\n".join(lines)




# ----------------- alpha logic (unchanged from your working version) -----------------
# (This section is the same as before; only worker send behavior is changed later.)
def analyze_symbol_alpha(symbol: str) -> List[str]:
    st = STATE.setdefault(symbol, {
        "ema_trend_4h": None,
        "ema_trend_1d": None,
        "rsi_zone_1h": None,
        "vol_spike_15m": False,
        "breakout_4h": None,
        "fib_zone_1d": None,
        "adx_zone_4h": None,
        "last_candle_pattern_4h": None,

        "atr_4h": None,
        "atr_1d": None,
        "atr_ext_4h": False,
        "pullback_zone_4h": False,
        "structure_4h": "neutral",
        "breakout_confirm_4h": None,
        "trend_bias": None,
        "trend_conf": None,
        "divergence_1h": None,
        "risk_flags": "",

        "taker_buy_ratio_15m": None,
        "cvd_delta": None,
        "ob_imbalance": None,
        "pressure": None,
        "zone": None,
    })

    changes: List[str] = []

    # 4h
    k4 = fetch_klines(symbol, "4h", 200)
    ema20_4h = ema50_4h = None
    close4 = None
    if k4:
        o4, h4, l4, c4, v4 = k4
        close4 = c4[-1]

        ema20_4h = ema(c4, 20)
        ema50_4h = ema(c4, 50)
        if ema20_4h and ema50_4h:
            if ema20_4h > ema50_4h * 1.002:
                trend4 = "bullish"
            elif ema20_4h < ema50_4h * 0.998:
                trend4 = "bearish"
            else:
                trend4 = "neutral"
            if trend4 != st["ema_trend_4h"]:
                st["ema_trend_4h"] = trend4
                changes.append(f"• EMA Trend (4h) → *{trend4.upper()}* (EMA20={ema20_4h:.4f}, EMA50={ema50_4h:.4f})")

        adx_val = adx(h4, l4, c4, 14)
        if adx_val is not None:
            if adx_val < 20:
                zone = "weak"
            elif adx_val < 40:
                zone = "moderate"
            else:
                zone = "strong"
            if zone != st["adx_zone_4h"]:
                st["adx_zone_4h"] = zone
                changes.append(f"• ADX (4h) → *{zone.upper()}* (ADX={adx_val:.2f})")

        struct = market_structure_from_pivots(h4, l4, window=3, lookback=120)
        if struct != st["structure_4h"]:
            st["structure_4h"] = struct
            changes.append(f"• Structure (4h) → *{struct.upper()}* (HH/HL vs LH/LL)")

        atr4 = atr(h4, l4, c4, 14)
        if atr4 is not None:
            atr4_r = float(round(atr4, 8))
            if st["atr_4h"] is None or abs(atr4_r - float(st["atr_4h"])) / (atr4_r if atr4_r else 1) > 0.10:
                st["atr_4h"] = atr4_r
                changes.append(f"• ATR (4h) → `{atr4_r}`")

            ext = False
            if ema20_4h and atr4 and atr4 > 0:
                ext = abs(close4 - ema20_4h) / atr4 >= 1.5
            if ext != st["atr_ext_4h"]:
                st["atr_ext_4h"] = ext
                changes.append(f"• Volatility Extension (4h) → *{'YES' if ext else 'NO'}* (|Price-EMA20| / ATR)")

        pb = False
        if ema20_4h and ema50_4h and close4 is not None and st["ema_trend_4h"] == "bullish":
            near20 = abs(close4 - ema20_4h) / ema20_4h <= 0.004
            near50 = abs(close4 - ema50_4h) / ema50_4h <= 0.004
            pb = near20 or near50
        if pb != st["pullback_zone_4h"]:
            st["pullback_zone_4h"] = pb
            changes.append(f"• Pullback Zone (4h) → *{'YES' if pb else 'NO'}* (near EMA20/EMA50 in bullish trend)")

        # Breakout (with reset)
        lookback = 40
        br = None
        rh = rl = None
        if len(h4) > lookback + 1:
            rh = max(h4[-lookback - 1:-1])
            rl = min(l4[-lookback - 1:-1])
            if close4 > rh * 1.001:
                br = "up"
            elif close4 < rl * 0.999:
                br = "down"

            if br != st["breakout_4h"]:
                st["breakout_4h"] = br
                if br == "up":
                    changes.append(f"• 🔼 Bullish Breakout (4h)\n    Price: `{close4:.4f}` vs range [{rl:.4f} - {rh:.4f}]")
                elif br == "down":
                    changes.append(f"• 🔽 Bearish Breakdown (4h)\n    Price: `{close4:.4f}` vs range [{rl:.4f} - {rh:.4f}]")
                else:
                    changes.append(f"• ⏹️ Breakout ended (4h) → back inside range [{rl:.4f} - {rh:.4f}] (Price `{close4:.4f}`)")

        confirm = None
        if st["breakout_4h"] in ("up", "down"):
            confirm = "confirmed" if st.get("vol_spike_15m", False) else "unconfirmed"
        if confirm != st["breakout_confirm_4h"]:
            st["breakout_confirm_4h"] = confirm
            if confirm is None:
                changes.append("• Breakout Confirmation (vol) → `none`")
            else:
                changes.append(f"• Breakout Confirmation (vol) → *{confirm.upper()}*")

        if len(o4) >= 2:
            op, hi, lo, cl = o4[-2], h4[-2], l4[-2], c4[-2]
            patt = detect_candle_pattern(op, hi, lo, cl)
            if patt != st["last_candle_pattern_4h"]:
                st["last_candle_pattern_4h"] = patt
                if patt:
                    changes.append(f"• Candle Pattern (4h) → *{patt}* (O={op:.4f}, H={hi:.4f}, L={lo:.4f}, C={cl:.4f})")
                else:
                    changes.append("• Candle Pattern (4h) → `none`")

    # 1D
    k1d = fetch_klines(symbol, "1d", 300)
    if k1d:
        o1, h1, l1, c1, v1 = k1d
        close1d = c1[-1]

        ema20_1d = ema(c1, 20)
        ema50_1d = ema(c1, 50)
        if ema20_1d and ema50_1d:
            if ema20_1d > ema50_1d * 1.002:
                t1 = "bullish"
            elif ema20_1d < ema50_1d * 0.998:
                t1 = "bearish"
            else:
                t1 = "neutral"
            if t1 != st["ema_trend_1d"]:
                st["ema_trend_1d"] = t1
                changes.append(f"• EMA Trend (1D) → *{t1.upper()}* (EMA20={ema20_1d:.4f}, EMA50={ema50_1d:.4f})")

        atr1 = atr(h1, l1, c1, 14)
        if atr1 is not None:
            atr1_r = float(round(atr1, 8))
            if st["atr_1d"] is None or abs(atr1_r - float(st["atr_1d"])) / (atr1_r if atr1_r else 1) > 0.10:
                st["atr_1d"] = atr1_r
                changes.append(f"• ATR (1D) → `{atr1_r}`")

        near = None
        if len(h1) >= 60:
            sh, sl = recent_swing_high_low(h1, l1, lookback=140, window=3)
            if sh is None or sl is None:
                sh = max(h1[-100:])
                sl = min(l1[-100:])
            diff = sh - sl
            if diff > 0:
                swing_up = True
                try:
                    idx_h = max(i for i, v in enumerate(h1[-140:]) if v == sh)
                    idx_l = max(i for i, v in enumerate(l1[-140:]) if v == sl)
                    swing_up = idx_l < idx_h
                except Exception:
                    swing_up = True

                if swing_up:
                    fibs = [("0.382", sh - diff * 0.382), ("0.5", sh - diff * 0.5), ("0.618", sh - diff * 0.618)]
                else:
                    fibs = [("0.382", sl + diff * 0.382), ("0.5", sl + diff * 0.5), ("0.618", sl + diff * 0.618)]

                for name, lvl in fibs:
                    if lvl != 0 and abs(close1d - lvl) / abs(lvl) < 0.003:
                        near = f"{name} ({lvl:.4f})"
                        break

        if near != st["fib_zone_1d"]:
            st["fib_zone_1d"] = near
            if near:
                changes.append(f"• Fibonacci (1D) → near *{near}*")
            else:
                changes.append("• Fibonacci (1D) → `none`")

    # 1h RSI + Divergence
    k1h = fetch_klines(symbol, "1h", 220)
    if k1h:
        closes_1h = k1h[3]
        rv = rsi(closes_1h, 14)
        if rv is not None:
            if rv >= 70:
                zone = "overbought"
            elif rv <= 30:
                zone = "oversold"
            else:
                zone = "neutral"
            if zone != st["rsi_zone_1h"]:
                st["rsi_zone_1h"] = zone
                changes.append(f"• RSI (1h) → *{zone.upper()}* (`{rv:.2f}`)")

            rsi_series = []
            for i in range(len(closes_1h)):
                val = rsi(closes_1h[:i + 1], 14)
                rsi_series.append(val if val is not None else float("nan"))
            first = next((x for x in rsi_series if isinstance(x, float) and not math.isnan(x)), None)
            div = None
            if first is not None:
                rsi_series = [first if (isinstance(x, float) and math.isnan(x)) else x for x in rsi_series]
                div = detect_rsi_divergence(closes_1h, rsi_series, window=3, lookback=120, min_rsi_delta=2.0)

            div_state = div if div else None
            if div_state != st["divergence_1h"]:
                st["divergence_1h"] = div_state
                if div_state is None:
                    changes.append("• RSI Divergence (1h) → `none`")
                else:
                    changes.append(f"• RSI Divergence (1h) → *{div_state.upper()}*")

    # 15m Volume Spike + Taker Buy Ratio
    k15_full = fetch_klines_full(symbol, "15m", 120)
    if k15_full:
        o15, h15, l15, c15, base15, quote15, tbq15 = k15_full
        if len(base15) > 20:
            cur = base15[-1]
            avg = sum(base15[-21:-1]) / 20
            spike = cur > avg * 2.5
            if spike != st["vol_spike_15m"]:
                st["vol_spike_15m"] = spike
                if spike:
                    changes.append(f"• Volume Spike (15m) → *YES* (current `{cur:.0f}`, avg `{avg:.0f}`)")
                else:
                    changes.append(f"• Volume Spike (15m) → *NO* (current `{cur:.0f}`, avg `{avg:.0f}`)")

        bratio = taker_buy_ratio_from_klines(quote15, tbq15, lookback=20)
        if bratio is not None:
            bratio_r = float(round(bratio, 4))
            if bratio_r != st.get("taker_buy_ratio_15m"):
                st["taker_buy_ratio_15m"] = bratio_r
                changes.append(f"• Taker Buy Ratio (15m) → `{bratio_r}`")

    # Pressure (CVD + Orderbook)
    cur_price = fetch_price(symbol)
    if cur_price is not None:
        cvd = fetch_agg_trades_delta(symbol, limit=1000)
        if cvd is not None:
            cvd_r = float(round(cvd, 2))
            prev = st.get("cvd_delta")
            if prev is None or (abs(cvd_r - float(prev)) / (abs(cvd_r) + 1e-9) > 0.25):
                st["cvd_delta"] = cvd_r
                changes.append(f"• CVD Δ (recent trades) → `{cvd_r}`")

        imb = fetch_depth_imbalance(symbol, limit=50, levels=20)
        if imb is not None:
            imb_r = float(round(imb, 4))
            prev = st.get("ob_imbalance")
            if prev is None or abs(imb_r - float(prev)) > 0.08:
                st["ob_imbalance"] = imb_r
                changes.append(f"• Orderbook Imbalance → `{imb_r}`")

        bratio = st.get("taker_buy_ratio_15m")
        cvd_v = st.get("cvd_delta")
        imb_v = st.get("ob_imbalance")
        pressure = "MIXED"
        buy_votes = 0
        sell_votes = 0
        if bratio is not None:
            if bratio > 0.55:
                buy_votes += 1
            elif bratio < 0.45:
                sell_votes += 1
        if cvd_v is not None:
            if cvd_v > 0:
                buy_votes += 1
            elif cvd_v < 0:
                sell_votes += 1
        if imb_v is not None:
            if imb_v > 0.10:
                buy_votes += 1
            elif imb_v < -0.10:
                sell_votes += 1

        if buy_votes >= 2 and sell_votes == 0:
            pressure = "BUYING"
        elif sell_votes >= 2 and buy_votes == 0:
            pressure = "SELLING"

        if pressure != st.get("pressure"):
            st["pressure"] = pressure
            changes.append(f"• Pressure → *{pressure}*")

        s4, r4 = closest_sr(symbol, "4h")
        s1, r1 = closest_sr(symbol, "1d")
        support = s4 if s4 is not None else s1
        resist = r4 if r4 is not None else r1

        near_support = support is not None and abs(cur_price - support) / cur_price <= 0.006
        near_resist = resist is not None and abs(cur_price - resist) / cur_price <= 0.006

        bias, conf = compute_trend_score(
            ema_1d=st.get("ema_trend_1d") or "neutral",
            ema_4h=st.get("ema_trend_4h") or "neutral",
            structure_4h=st.get("structure_4h") or "neutral",
            breakout_4h=st.get("breakout_4h"),
            rsi_zone_1h=st.get("rsi_zone_1h") or "neutral",
            adx_zone_4h=st.get("adx_zone_4h") or "weak",
        )
        if bias != st.get("trend_bias") or conf != st.get("trend_conf"):
            st["trend_bias"] = bias
            st["trend_conf"] = conf
            changes.append(f"• Trend Score → *{bias.upper()}* (Confidence `{conf}`/100)")

        zone = "WAIT"
        if near_support and pressure == "BUYING" and bias != "bearish" and not st.get("atr_ext_4h", False):
            zone = "SUPPORT-BUY"
        elif near_resist and (pressure == "SELLING" or st.get("divergence_1h") == "bearish" or bias == "bearish"):
            zone = "RESIST-SELL"
        elif near_support and pressure == "SELLING":
            zone = "SUPPORT-WEAK"
        elif near_resist and pressure == "BUYING":
            zone = "RESIST-STRONG"

        if zone != st.get("zone"):
            st["zone"] = zone
            changes.append(f"• Zone → `{zone}`")

    # Risk Flags
    flags = []
    if st.get("atr_ext_4h"):
        flags.append("extended")
    if st.get("rsi_zone_1h") == "overbought" and st.get("breakout_4h") == "up":
        flags.append("chasing_risk")
    if st.get("rsi_zone_1h") == "overbought" and st.get("breakout_4h") is None:
        flags.append("overbought")
    if st.get("rsi_zone_1h") == "oversold" and st.get("ema_trend_1d") == "bearish":
        flags.append("catching_falling_knife_risk")
    if st.get("divergence_1h") == "bearish":
        flags.append("bearish_divergence")
    if st.get("divergence_1h") == "bullish":
        flags.append("bullish_divergence")
    if st.get("pressure") == "SELLING" and st.get("zone") in ("SUPPORT-BUY", "SUPPORT-WEAK"):
        flags.append("sell_pressure_at_support")

    flags_str = ",".join(sorted(set(flags)))
    if flags_str != st["risk_flags"]:
        st["risk_flags"] = flags_str
        changes.append(f"• Risk Flags → `{flags_str or 'none'}`")

    if not changes:
        return []

    msg = "\n".join([
        f"📊 *Alpha Update* for *{symbol}*:",
        "",
        "*Changes:*",
        *changes,
        "",
        "*Summary:*",
        f"  • Zone: `{st.get('zone') or 'WAIT'}`",
        f"  • Pressure: `{st.get('pressure') or 'MIXED'}`",
        f"  • Taker Buy Ratio (15m): `{st.get('taker_buy_ratio_15m') if st.get('taker_buy_ratio_15m') is not None else 'n/a'}`",
        f"  • CVD Δ (recent): `{st.get('cvd_delta') if st.get('cvd_delta') is not None else 'n/a'}`",
        f"  • Orderbook Imbalance: `{st.get('ob_imbalance') if st.get('ob_imbalance') is not None else 'n/a'}`",
        f"  • Trend Score: `{st.get('trend_bias','neutral')}` (conf `{st.get('trend_conf','?')}`/100)",
        f"  • EMA Trend 4h: `{st.get('ema_trend_4h','unknown')}`",
        f"  • EMA Trend 1D: `{st.get('ema_trend_1d','unknown')}`",
        f"  • Structure 4h: `{st.get('structure_4h','neutral')}`",
        f"  • RSI (1h) zone: `{st.get('rsi_zone_1h','unknown')}`",
        f"  • RSI Divergence (1h): `{st.get('divergence_1h') or 'none'}`",
        f"  • ADX (4h) zone: `{st.get('adx_zone_4h','unknown')}`",
        f"  • Fib (1D) zone: `{st.get('fib_zone_1d') or 'none'}`",
        f"  • Breakout (4h): `{st.get('breakout_4h') or 'none'}`",
        f"  • Breakout Confirm (vol): `{st.get('breakout_confirm_4h') or 'none'}`",
        f"  • Pullback Zone (4h): `{'YES' if st.get('pullback_zone_4h') else 'NO'}`",
        f"  • Vol Extension (4h): `{'YES' if st.get('atr_ext_4h') else 'NO'}`",
        f"  • ATR 4h: `{st.get('atr_4h') or 'n/a'}`",
        f"  • ATR 1D: `{st.get('atr_1d') or 'n/a'}`",
        f"  • Last Candle (4h): `{st.get('last_candle_pattern_4h') or 'none'}`",
        f"  • Volume Spike (15m): `{'YES' if st.get('vol_spike_15m', False) else 'NO'}`",
        f"  • Risk Flags: `{st.get('risk_flags') or 'none'}`",
    ])
    return [msg]


# ----------------- NEW commands: pause/continue -----------------
@bot.message_handler(commands=["pausealpha"])
def cmd_pause_alpha(message):
    global ALPHA_ALERTS_ENABLED
    if not is_authorized(message):
        return
    ALPHA_ALERTS_ENABLED = False
    save_settings()
    bot.reply_to(message, "⏸️ Alpha alerts are now *PAUSED* on Telegram.\n✅ Google Sheets will still update on changes.")


@bot.message_handler(commands=["continuealpha"])
def cmd_continue_alpha(message):
    global ALPHA_ALERTS_ENABLED
    if not is_authorized(message):
        return
    ALPHA_ALERTS_ENABLED = True
    save_settings()
    bot.reply_to(message, "▶️ Alpha alerts are now *ENABLED* on Telegram (normal behavior resumed).")


@bot.message_handler(commands=["pausesr"])
def cmd_pause_sr(message):
    global SR_ALERTS_ENABLED
    if not is_authorized(message):
        return
    SR_ALERTS_ENABLED = False
    save_settings()
    bot.reply_to(message, "⏸️ SR trigger alerts are now *PAUSED* on Telegram.\n(Triggers will be queued and sent when you resume.)")


@bot.message_handler(commands=["continuesr"])
def cmd_continue_sr(message):
    global SR_ALERTS_ENABLED, PENDING_SR_MESSAGES
    if not is_authorized(message):
        return
    SR_ALERTS_ENABLED = True
    save_settings()
    bot.reply_to(message, "▶️ SR trigger alerts are now *ENABLED* on Telegram (normal behavior resumed).")

    # Flush queued SR trigger messages
    if PENDING_SR_MESSAGES:
        bot.send_message(message.chat.id, f"📬 Flushing `{len(PENDING_SR_MESSAGES)}` queued SR trigger(s):")
        for msg in PENDING_SR_MESSAGES[:50]:
            bot.send_message(message.chat.id, msg)
        if len(PENDING_SR_MESSAGES) > 50:
            bot.send_message(message.chat.id, f"…and `{len(PENDING_SR_MESSAGES) - 50}` more queued SR triggers (not shown to avoid spam).")
        PENDING_SR_MESSAGES = []


# ----------------- existing commands -----------------
@bot.message_handler(commands=["start", "help", "alpha"])
def cmd_help(message):
    if not is_authorized(message):
        return
    bot.reply_to(
        message,
        "🤖 *Alpha Technical Indicator Alert Bot*\n\n"
        "*Alpha monitoring*\n"
        "• `alpha inj btc eth`\n"
        "• `delalpha inj btc`\n"
        "• `clearalpha`\n"
        "• `/alphaS` or `/alphas`\n"
        "• `/pausealpha` / `/continuealpha`\n\n"
        "*Manual alerts*\n"
        "• `alert inj5.60` (once)\n"
        "• `alert inj5.60 A` (always)\n"
        "• `/alerts`\n"
        "• `/delalerts` or `/delalerts inj`\n\n"
        "*SR alerts (separate)*\n"
        "• `SR inj`\n"
        "• `/sralerts`\n"
        "• `/delsralerts` or `/delsralerts inj`\n"
        "• `/pausesr` / `/continuesr`\n\n"
        "*Signals*\n"
        "• `/signal inj`\n"
        "• `/mngsignal`\n"
        "• `/delinvalidsignal`\n\n"
        "Data source: *public Binance endpoints only*.\n"
        "Worker: every 60 seconds.\n"
        "Alpha updates: 1 combined message per symbol when any alpha state changes."
    )


@bot.message_handler(commands=["alphaS", "alphas"])
def cmd_status(message):
    if not is_authorized(message):
        return
    if not ALPHA_SYMBOLS:
        bot.reply_to(message, "📭 No coins monitored. Use `alpha inj` to start.")
        return
    lines = ["📊 *Alpha Status*"]
    lines.append(f"\nAlpha alerts on Telegram: `{'ENABLED' if ALPHA_ALERTS_ENABLED else 'PAUSED'}`")
    lines.append(f"SR alerts on Telegram: `{'ENABLED' if SR_ALERTS_ENABLED else 'PAUSED'}`")
    if not SR_ALERTS_ENABLED and PENDING_SR_MESSAGES:
        lines.append(f"Queued SR triggers: `{len(PENDING_SR_MESSAGES)}`")

    for symbol in sorted(ALPHA_SYMBOLS):
        st = STATE.get(symbol, {})
        lines.append(
            f"\n*{symbol}*:\n"
            f"  • Zone: `{st.get('zone') or 'WAIT'}`\n"
            f"  • Pressure: `{st.get('pressure') or 'MIXED'}`\n"
            f"  • Taker Buy Ratio (15m): `{st.get('taker_buy_ratio_15m') if st.get('taker_buy_ratio_15m') is not None else 'n/a'}`\n"
            f"  • CVD Δ (recent): `{st.get('cvd_delta') if st.get('cvd_delta') is not None else 'n/a'}`\n"
            f"  • Orderbook Imbalance: `{st.get('ob_imbalance') if st.get('ob_imbalance') is not None else 'n/a'}`\n"
            f"  • Trend Score: `{st.get('trend_bias','neutral')}` (conf `{st.get('trend_conf','?')}`/100)\n"
            f"  • EMA Trend 4h: `{st.get('ema_trend_4h','unknown')}`\n"
            f"  • EMA Trend 1D: `{st.get('ema_trend_1d','unknown')}`\n"
            f"  • Structure 4h: `{st.get('structure_4h','neutral')}`\n"
            f"  • RSI (1h) zone: `{st.get('rsi_zone_1h','unknown')}`\n"
            f"  • RSI Divergence (1h): `{st.get('divergence_1h') or 'none'}`\n"
            f"  • ADX (4h) zone: `{st.get('adx_zone_4h','unknown')}`\n"
            f"  • Fib (1D) zone: `{st.get('fib_zone_1d') or 'none'}`\n"
            f"  • Breakout (4h): `{st.get('breakout_4h') or 'none'}`\n"
            f"  • Breakout Confirm (vol): `{st.get('breakout_confirm_4h') or 'none'}`\n"
            f"  • Pullback Zone (4h): `{'YES' if st.get('pullback_zone_4h') else 'NO'}`\n"
            f"  • Vol Extension (4h): `{'YES' if st.get('atr_ext_4h') else 'NO'}`\n"
            f"  • ATR 4h: `{st.get('atr_4h') or 'n/a'}`\n"
            f"  • ATR 1D: `{st.get('atr_1d') or 'n/a'}`\n"
            f"  • Last Candle (4h): `{st.get('last_candle_pattern_4h') or 'none'}`\n"
            f"  • Volume Spike (15m): `{'YES' if st.get('vol_spike_15m', False) else 'NO'}`\n"
            f"  • Risk Flags: `{st.get('risk_flags') or 'none'}`"
        )
    reply_long(message.chat.id, "\n".join(lines))


@bot.message_handler(func=lambda m: m.text and m.text.strip().lower().startswith("alpha "))
def cmd_alpha_add(message):
    if not is_authorized(message):
        return
    parts = message.text.strip().split()
    if len(parts) < 2:
        bot.reply_to(message, "Use: `alpha COIN [COIN2 ...]`")
        return
    added = []
    for coin in parts[1:]:
        sym = _coin_to_symbol(coin)
        ALPHA_SYMBOLS.add(sym)
        added.append(sym)
    save_alpha_symbols()
    bot.reply_to(message, "✅ Alpha monitoring enabled for:\n" + "\n".join(f"- *{s}*" for s in added))


@bot.message_handler(func=lambda m: m.text and m.text.strip().lower().startswith("delalpha"))
def cmd_alpha_del(message):
    if not is_authorized(message):
        return
    parts = message.text.strip().split()
    if len(parts) < 2:
        bot.reply_to(message, "Use: `delalpha COIN [COIN2 ...]`")
        return
    removed = []
    for coin in parts[1:]:
        sym = _coin_to_symbol(coin)
        if sym in ALPHA_SYMBOLS:
            ALPHA_SYMBOLS.remove(sym)
            STATE.pop(sym, None)
            removed.append(sym)
    save_alpha_symbols()
    bot.reply_to(message, "🗑️ Disabled:\n" + ("\n".join(f"- *{s}*" for s in removed) if removed else "None"))


@bot.message_handler(func=lambda m: m.text and m.text.strip().lower() == "clearalpha")
def cmd_alpha_clear(message):
    if not is_authorized(message):
        return
    ALPHA_SYMBOLS.clear()
    STATE.clear()
    save_alpha_symbols()
    bot.reply_to(message, "🧹 All alpha monitoring cleared.")


@bot.message_handler(commands=["alerts"])
def cmd_list_alerts(message):
    if not is_authorized(message):
        return
    if not MANUAL_ALERTS:
        bot.reply_to(message, "📭 No manual alerts set.")
        return
    lines = ["🔔 *Manual Alerts*"]
    for a in MANUAL_ALERTS:
        lines.append(f"• *{a.symbol}* @ `{a.price}` ({a.frequency})")
    reply_long(message.chat.id, "\n".join(lines))


@bot.message_handler(commands=["delalerts"])
def cmd_delalerts(message):
    if not is_authorized(message):
        return
    parts = (message.text or "").split()
    if len(parts) == 1:
        MANUAL_ALERTS.clear()
        save_manual_alerts()
        bot.reply_to(message, "🧹 Deleted ALL manual alerts.")
        return
    coin = parts[1].strip().upper()
    sym = _coin_to_symbol(coin)
    before = len(MANUAL_ALERTS)
    MANUAL_ALERTS[:] = [a for a in MANUAL_ALERTS if a.symbol != sym]
    save_manual_alerts()
    bot.reply_to(message, f"🗑️ Deleted {before - len(MANUAL_ALERTS)} manual alert(s) for *{sym}*.")


@bot.message_handler(commands=["sralerts"])
def cmd_list_sralerts(message):
    if not is_authorized(message):
        return
    if not SR_ALERTS:
        bot.reply_to(message, "📭 No SR alerts set.")
        return
    lines = ["🧭 *SR Alerts*"]
    for a in SR_ALERTS:
        lines.append(f"• *{a.symbol}* {a.timeframe} {a.level_type} @ `{a.price}` ({a.frequency})")
    reply_long(message.chat.id, "\n".join(lines))


@bot.message_handler(commands=["delsralerts"])
def cmd_delsralerts(message):
    if not is_authorized(message):
        return
    parts = (message.text or "").split()
    if len(parts) == 1:
        SR_ALERTS.clear()
        save_sr_alerts()
        bot.reply_to(message, "🧹 Deleted ALL SR alerts.")
        return
    coin = parts[1].strip().upper()
    sym = _coin_to_symbol(coin)
    before = len(SR_ALERTS)
    SR_ALERTS[:] = [a for a in SR_ALERTS if a.symbol != sym]
    save_sr_alerts()
    bot.reply_to(message, f"🗑️ Deleted {before - len(SR_ALERTS)} SR alert(s) for *{sym}*.")


@bot.message_handler(func=lambda m: m.text and m.text.strip().lower().startswith("sr "))
def cmd_sr(message):
    if not is_authorized(message):
        return
    parts = message.text.strip().split()
    if len(parts) < 2:
        bot.reply_to(message, "Use: `SR COIN` (example: SR inj)")
        return
    sym = _coin_to_symbol(parts[1])
    text, levels = sr_command_response(sym)
    SR_PENDING[message.chat.id] = {"symbol": sym, "levels": levels}
    reply_long(message.chat.id, text)


@bot.message_handler(commands=["signal"])
def cmd_signal(message):
    _handle_signal_command(message)

def _style_from_flag(flag: str) -> Optional[str]:
    flag = (flag or "").strip()
    if flag == "1":
        return "SCALP"
    if flag == "2":
        return "INTRADAY"
    if flag == "3":
        return "SWING"
    return None


def _handle_signal_command(message, style_only: Optional[str] = None):
    if not is_authorized(message):
        return

    parts = (message.text or "").split()
    if len(parts) < 2:
        bot.reply_to(
            message,
            "Use:\n"
            "• `/signal COIN [COIN2 ...]`  → up to 3 setups (scalp/intraday/swing)\n"
            "• `/signal 1 COIN [COIN2 ...]` → scalp only\n"
            "• `/signal2 COIN [COIN2 ...]` → intraday only\n"
            "• `/signal3 COIN [COIN2 ...]` → swing only"
        )
        return

    # Support "/signal 1 coin coin" format
    coins = parts[1:]
    if style_only is None:
        maybe_style = _style_from_flag(coins[0]) if coins else None
        if maybe_style is not None:
            style_only = maybe_style
            coins = coins[1:]

    if not coins:
        bot.reply_to(message, "Please provide coin(s). Example: `/signal 1 inj btc`")
        return

    out_msgs: List[str] = []
    created_any = False

    for coin in coins:
        sym = _coin_to_symbol(coin)

        # (Optional) warm alpha state; doesn't affect futures signals
        try:
            _ = analyze_symbol_alpha(sym)
        except Exception:
            pass

        sigs = build_futures_signals(sym)
        if style_only:
            sigs = [s for s in sigs if getattr(s, "style", "") == style_only]

        if not sigs:
            mp = fetch_futures_mark_price(sym)
            out_msgs.append(
                f"⏸️ No FUTURES setup for *{sym}*"
                + (f" ({style_only})" if style_only else "")
                + f". Mark: `{_fmt(mp,8) if mp else 'n/a'}`"
            )
            continue

        # Default: allow up to 3 styles; style_only: just those returned (likely 1)
        max_take = 3 if not style_only else 3
        for sig in sigs[:max_take]:
            SIGNALS.append(sig)
            _save_signals()
            signals_sheet_upsert(sig)
            created_any = True

            show_p = sig.mark_price if sig.mark_price is not None else fetch_futures_mark_price(sym)
            out_msgs.append(format_signal_message(sig, show_p))

    if out_msgs:
        reply_long(message.chat.id, "\n\n" + ("─" * 20) + "\n\n".join(out_msgs))
    else:
        bot.reply_to(message, "No output.")

    if created_any:
        bot.send_message(message.chat.id, "✅ Futures signals generated. Tracking will continue in background.")


@bot.message_handler(commands=["signal"])
def cmd_signal(message):
    # /signal coin... or /signal 1 coin...
    _handle_signal_command(message, style_only=None)

@bot.message_handler(commands=["signal1"])
def cmd_signal1(message):
    _handle_signal_command(message, style_only="SCALP")

@bot.message_handler(commands=["signal2"])
def cmd_signal2(message):
    _handle_signal_command(message, style_only="INTRADAY")

@bot.message_handler(commands=["signal3"])
def cmd_signal3(message):
    _handle_signal_command(message, style_only="SWING")




@bot.message_handler(commands=["mngsignal"])
def cmd_mngsignal(message):
    if not is_authorized(message):
        return
    if not SIGNALS:
        bot.reply_to(message, "📭 No signals yet.")
        return
    last = SIGNALS[-20:]
    lines = ["📚 *Signal History* (last 20)"]
    for s in reversed(last):
        lines.append(
            f"\n• `{s.signal_id}` | *{s.symbol}* | {s.side} | *{s.status}* | EntryHit: {'YES' if s.entry_hit else 'NO'} | Created `{s.created_utc}`"
        )
        if s.status == "INVALID" and s.invalid_reason:
            lines.append(f"  └ Invalid: `{s.invalid_reason}`")
    reply_long(message.chat.id, "\n".join(lines))


@bot.message_handler(commands=["delinvalidsignal"])
def cmd_delinvalidsignal(message):
    if not is_authorized(message):
        return
    global SIGNALS
    before = len(SIGNALS)
    SIGNALS = [s for s in SIGNALS if s.status != "INVALID"]
    _save_signals()
    bot.reply_to(message, f"🧹 Deleted {before - len(SIGNALS)} invalid signal(s).")

@bot.message_handler(commands=["catchup"])
def cmd_catchup(message):
    if not is_authorized(message):
        return
    n = catchup_replay_signals(chat_id=message.chat.id)
    bot.reply_to(message, f"✅ Catch-up done. Updated {n} signal(s).")


# Catch-all text handler does NOT swallow /commands
@bot.message_handler(func=lambda m: bool(getattr(m, "text", None)), content_types=["text"])
def handle_text(message):
    if not is_authorized(message):
        return

    t = (message.text or "").strip()
    if not t:
        return

    # Let command handlers work
    if t.startswith("/"):
        return

    # SR confirmation flow
    if message.chat.id in SR_PENDING and t.lower().startswith("yes"):
        freq = "once"
        if re.search(r"\byes\s+a\b", t.lower()):
            freq = "always"
        pending = SR_PENDING.pop(message.chat.id, None)
        if pending:
            levels: List[SRAlert] = pending["levels"]
            added = 0
            for a in levels:
                a.frequency = freq
                dup = False
                for ex in SR_ALERTS:
                    if ex.symbol == a.symbol and ex.timeframe == a.timeframe and ex.level_type == a.level_type:
                        if abs(ex.price - a.price) / a.price < 0.0005:
                            dup = True
                            break
                if not dup:
                    SR_ALERTS.append(a)
                    added += 1
            save_sr_alerts()
            bot.reply_to(message, f"✅ Added {added} SR alert(s) for *{pending['symbol']}* with frequency *{freq}*.")
        return

    # Manual alerts
    ma = parse_manual_alert(t)
    if ma:
        updated = False
        for ex in MANUAL_ALERTS:
            if ex.symbol == ma.symbol and abs(ex.price - ma.price) / ma.price < 0.0005:
                ex.frequency = ma.frequency
                updated = True
                break
        if not updated:
            MANUAL_ALERTS.append(ma)
        save_manual_alerts()
        bot.reply_to(message, f"✅ Manual alert set: *{ma.symbol}* @ `{ma.price}` ({ma.frequency})")
        return

    bot.reply_to(
        message,
        "I understand:\n"
        "• `alpha COIN [COIN2 ...]`\n"
        "• `delalpha COIN [COIN2 ...]`\n"
        "• `clearalpha`\n"
        "• `alert inj5.60 [A]`\n"
        "• `SR inj`\n"
        "• `/signal inj`\n"
        "• `/mngsignal`\n"
        "• `/delinvalidsignal`\n"
        "• `/pausealpha` / `/continuealpha`\n"
        "• `/pausesr` / `/continuesr`\n"
        "• `/alerts`, `/delalerts [coin]`\n"
        "• `/sralerts`, `/delsralerts [coin]`\n"
        "• `/alphaS` or `/alphas`"
    )


# ----------------- worker -----------------
def alpha_worker_loop(poll_interval=60):
    logger.info("Worker started: %ss", poll_interval)

    chat_id = ALLOWED_USER_ID if ALLOWED_USER_ID != 0 else None
    if chat_id is None:
        logger.warning("ALLOWED_USER_ID is 0. Background sends need a fixed chat_id; set TELEGRAM_ALLOWED_USER_ID.")

    

    while True:
        try:
            # ---------------- collect symbols ----------------
            # Alpha/Manual/SR use SPOT prices (public /api/v3)
            spot_symbols_needed = set(ALPHA_SYMBOLS)
            spot_symbols_needed |= {a.symbol for a in MANUAL_ALERTS}
            spot_symbols_needed |= {a.symbol for a in SR_ALERTS}

            # Signals: split futures vs spot signals
            spot_sig_syms = {s.symbol for s in SIGNALS if s.status in ("ACTIVE", "RUNNING") and not bool(getattr(s, "style", ""))}
            fut_sig_syms  = {s.symbol for s in SIGNALS if s.status in ("ACTIVE", "RUNNING") and bool(getattr(s, "style", ""))}

            spot_symbols_needed |= spot_sig_syms

            # ---------------- fetch SPOT prices once ----------------
            prices: Dict[str, float] = {}
            for sym in spot_symbols_needed:
                p = fetch_price(sym)
                if p is not None:
                    prices[sym] = p

            # ---------------- fetch FUTURES mark prices once ----------------
            fut_prices: Dict[str, float] = {}
            for sym in fut_sig_syms:
                mp = fetch_futures_mark_price(sym)
                if mp is not None:
                    fut_prices[sym] = mp

            # ---------------- alpha + alerts + signals ----------------
            if chat_id is not None:
                # Alpha updates
                for sym in list(ALPHA_SYMBOLS):
                    msgs = analyze_symbol_alpha(sym)

                    # Sheets: update ONLY when alpha state changes (msgs non-empty)
                    if msgs:
                        sheets_update_symbol_row(sym, prices.get(sym), STATE.get(sym, {}))

                    # Telegram: gated by pause flag
                    if msgs and ALPHA_ALERTS_ENABLED:
                        for msg in msgs:
                            bot.send_message(chat_id, msg)

                # Manual alerts (unchanged)
                check_manual_alerts(chat_id, prices)

                # SR alerts (send or queue)
                check_sr_alerts(chat_id, prices)

                # ---------------- Signals tracking ----------------
                any_sig_changed = False

                for sig in SIGNALS:
                    if sig.status not in ("ACTIVE", "RUNNING"):
                        continue

                    is_futures_sig = bool(getattr(sig, "style", ""))
                    curp = fut_prices.get(sig.symbol) if is_futures_sig else prices.get(sig.symbol)
                    if curp is None:
                        continue

                    st = STATE.get(sig.symbol, {})
                    valid, why, entry_hit_now = is_signal_still_valid(sig, float(curp), st)
                    changed = False

                    # ACTIVE -> RUNNING on first touched entry
                    # ACTIVE -> RUNNING with entry confirmation (futures only)
                    if sig.status == "ACTIVE" and (not sig.entry_hit):
                        if is_futures_sig:
                            # Use last CLOSED 1m candle to confirm (anti-wick)
                            kl2 = fetch_futures_klines(sig.symbol, "1m", limit=2)
                            if kl2 and len(kl2) >= 2:
                                k = kl2[-2]  # last CLOSED candle
                                lo = float(k[3])
                                hi = float(k[2])
                                cl = float(k[4])

                                touched = _touches_entry(sig, lo, hi)
                                close_in_zone = (sig.entry_low <= cl <= sig.entry_high)

                                if touched and close_in_zone:
                                    sig.entry_hit = True
                                    sig.entry_price = _conservative_entry_price(sig)  # or cl if you prefer exact
                                    sig.entry_hit_utc = _utc_now_str()
                                    sig.status = "RUNNING"
                                    changed = True
                        else:
                            # SPOT: keep old behavior
                            if entry_hit_now and not sig.entry_hit:
                                sig.entry_hit = True
                                sig.entry_price = float(curp)  # first touched price approximation
                                sig.entry_hit_utc = _utc_now_str()
                                sig.status = "RUNNING"
                                changed = True


                    # ACTIVE invalidation before entry => auto-remove from JSON + sheet
                    if sig.status == "ACTIVE" and not valid:
                        # notify BEFORE deletion so you know what happened
                        try:
                            bot.send_message(
                                chat_id,
                                "🗑️ *Signal Deleted (Invalid before entry)*\n"
                                f"• Symbol: *{sig.symbol}*\n"
                                f"• Side: *{sig.side}*\n"
                                f"• Signal ID: `{sig.signal_id}`\n"
                                f"• Reason: `{why or 'Invalidated by market condition'}`\n"
                                f"• Entry Zone: `{_fmt(sig.entry_low,8)}` – `{_fmt(sig.entry_high,8)}`\n"
                                f"• Current Price: `{_fmt(curp,8)}`"
                            )
                        except Exception:
                            pass

                        # remove from sheet + memory list
                        signals_sheet_delete(sig.signal_id)

                        try:
                            SIGNALS.remove(sig)
                        except ValueError:
                            pass

                        _save_signals()
                        continue



                    # RUNNING: TP/SL (wick-safe)
                    if sig.status == "RUNNING":
                        entry_price = sig.entry_price if sig.entry_price is not None else float(curp)

                        if is_futures_sig:
                            lo, hi = fetch_futures_recent_hilo(sig.symbol, interval="1m", lookback=2)
                        else:
                            lo, hi = fetch_recent_hilo(sig.symbol, interval="1m", lookback=2)

                        if lo is None or hi is None:
                            lo = float(curp)
                            hi = float(curp)

                        # ---- SL hit check ----
                        if not sig.sl_hit:
                            sl_hit_now = False
                            if sig.side == "BUY" and lo <= sig.sl:
                                sl_hit_now = True
                            elif sig.side == "SELL" and hi >= sig.sl:
                                sl_hit_now = True

                            if sl_hit_now:
                                sig.sl_hit = True
                                _book_sl(sig, entry_price)

                                # partial completion rules
                                if sig.tp1_hit or sig.tp2_hit or sig.tp3_hit:
                                    sig.status = "COMPLETED"
                                    if sig.tp3_hit:
                                        sig.invalid_reason = "Completed (TP3 hit, then trailing SL)"
                                    elif sig.tp2_hit:
                                        sig.invalid_reason = "Completed partial (TP2 hit, then trailing SL)"
                                    else:
                                        sig.invalid_reason = "Completed partial (TP1 hit, then trailing SL)"
                                else:
                                    sig.status = "INVALID"
                                    sig.invalid_reason = "SL hit"

                                changed = True

                        # ---- TP checks only if still running ----
                        if sig.status == "RUNNING":
                            tp1_hit_now = (sig.side == "BUY" and hi >= sig.tp1) or (sig.side == "SELL" and lo <= sig.tp1)
                            if (not sig.tp1_hit) and tp1_hit_now:
                                sig.tp1_hit = True
                                _book_tp(sig, 1, entry_price)

                                old_sl = sig.sl
                                sig.sl = float(entry_price)  # move SL to entry
                                changed = True

                                bot.send_message(
                                    chat_id,
                                    f"✅ *{sig.symbol}* TP1 hit — SL moved to *ENTRY* (`{_fmt(old_sl,8)}` → `{_fmt(sig.sl,8)}`)"
                                )

                            tp2_hit_now = (sig.side == "BUY" and hi >= sig.tp2) or (sig.side == "SELL" and lo <= sig.tp2)
                            if sig.tp1_hit and (not sig.tp2_hit) and tp2_hit_now:
                                sig.tp2_hit = True
                                _book_tp(sig, 2, entry_price)

                                old_sl = sig.sl
                                sig.sl = float(sig.tp1)  # move SL to TP1
                                changed = True

                                bot.send_message(
                                    chat_id,
                                    f"✅ *{sig.symbol}* TP2 hit — SL moved to *TP1* (`{_fmt(old_sl,8)}` → `{_fmt(sig.sl,8)}`)"
                                )

                            tp3_hit_now = (sig.side == "BUY" and hi >= sig.tp3) or (sig.side == "SELL" and lo <= sig.tp3)
                            if sig.tp2_hit and (not sig.tp3_hit) and tp3_hit_now:
                                sig.tp3_hit = True
                                _book_tp(sig, 3, entry_price)

                                old_sl = sig.sl
                                sig.sl = float(sig.tp2)  # move SL to TP2
                                sig.status = "COMPLETED"
                                sig.invalid_reason = "Completed (TP1+TP2+TP3 hit)"
                                changed = True

                                bot.send_message(
                                    chat_id,
                                    f"✅ *{sig.symbol}* TP3 hit — SL moved to *TP2* (`{_fmt(old_sl,8)}` → `{_fmt(sig.sl,8)}`) — *COMPLETED*"
                                )

                            # Market-flip invalidation while RUNNING
                            if not valid and sig.status == "RUNNING":
                                sig.status = "INVALID"
                                sig.invalid_reason = why or "Invalidated by market condition while running"
                                changed = True

                    # ---- Persist + notify on ANY change ----
                    if changed:
                        sig.last_update_utc = _utc_now_str()
                        signals_sheet_upsert(sig)  # ✅ entry/tp/sl/sl-move updates go to sheet
                        any_sig_changed = True

                        # full snapshot
                        bot.send_message(chat_id, "🧾 *Signal Update*\n" + format_signal_message(sig, float(curp)))

                if any_sig_changed:
                    _save_signals()

            # Update LAST_PRICE for cross/touch detection in alerts
            for sym, p in prices.items():
                LAST_PRICE[sym] = p

            time.sleep(poll_interval)

        except Exception as e:
            logger.error("Worker error: %s", e)
            time.sleep(poll_interval)


# ----------------- main -----------------
if __name__ == "__main__":
    load_settings()
    load_alpha_symbols()
    load_manual_alerts()
    load_sr_alerts()
    _load_signals()

    t = threading.Thread(target=alpha_worker_loop, kwargs={"poll_interval": 60}, daemon=True)
    t.start()

    logger.info("Alpha bot running. Alpha alerts enabled=%s, SR alerts enabled=%s", ALPHA_ALERTS_ENABLED, SR_ALERTS_ENABLED)
    try:
        # auto replay after restart (conservative SL-first)
        catchup_replay_signals(chat_id=ALLOWED_USER_ID if ALLOWED_USER_ID else None)
    except Exception as e:
        logger.error("Catch-up failed: %s", e)

    bot.infinity_polling(skip_pending=True, timeout=60, long_polling_timeout=60)
