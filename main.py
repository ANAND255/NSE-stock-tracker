import time
import sqlite3
import requests
import pytz
import pandas as pd
import yfinance as yf
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed

# ══════════════════════════════════════════════════════════════════════════════
#  CONFIGURATION
# ══════════════════════════════════════════════════════════════════════════════

import os

POWER_BI_URL = os.getenv("POWER_BI_URL", "").strip()

# Top 15 NSE stocks by market capitalisation (re-check every few months)
STOCK_SYMBOLS = [
    "RELIANCE.NS",    # 1.  Reliance Industries
    "HDFCBANK.NS",    # 2.  HDFC Bank
    "BHARTIARTL.NS",  # 3.  Bharti Airtel
    "ICICIBANK.NS",   # 4.  ICICI Bank
    "SBIN.NS",        # 5.  State Bank of India
    "TCS.NS",         # 6.  Tata Consultancy Services
    "BAJFINANCE.NS",  # 7.  Bajaj Finance
    "LT.NS",          # 8.  Larsen & Toubro
    "HINDUNILVR.NS",  # 9.  Hindustan Unilever
    "SUNPHARMA.NS",   # 10. Sun Pharmaceutical
    "ADANIPOWER.NS",  # 11. Adani Power
    "MARUTI.NS",      # 12. Maruti Suzuki
    "AXISBANK.NS",    # 13. Axis Bank
    "ADANIENT.NS",    # 14. Adani Enterprises
    "ADANIPORTS.NS",  # 15. Adani Ports & SEZ
]

MARKET_TZ             = pytz.timezone("Asia/Kolkata")
MARKET_OPEN           = (9,  15)   # 9:15 AM IST
MARKET_CLOSE          = (15, 30)   # 3:30 PM IST
CYCLE_SLEEP           = 60         # seconds between fetch cycles
IDLE_SLEEP            = 300        # seconds to wait when market is closed
RETRY_LIMIT           = 3          # Power BI push retries
ANOMALY_WINDOW        = 20         # rolling tick window for anomaly detection
MAX_WORKERS           = 3          # parallel threads — reduced for yfinance
STAGGER_SLEEP         = 2          # seconds between parallel fetches
DB_RETENTION_DAYS     = 7          # rolling SQLite window in days
BACKTEST_LOOKBACK_MIN = 15         # minutes ahead used to grade past signals
DB_PATH               = "stock_data.db"

# ══════════════════════════════════════════════════════════════════════════════
#  IN-MEMORY SESSION STATE
# ══════════════════════════════════════════════════════════════════════════════

session_open  = {}   # symbol → opening price seen at first tick of the day
price_history = {}   # symbol → recent prices for anomaly detection
vwap_state    = {}   # symbol → cumulative VWAP numerator and denominator

# ══════════════════════════════════════════════════════════════════════════════
#  DATABASE — rolling 7-day SQLite store
#  WHY SQLite: stores historical ticks locally so the signal_hit_rate()
#  function can query past signal patterns and estimate how often a given
#  signal score was followed by a price increase in the next 15 minutes.
#  Auto-cleanup keeps the database small — only the last 7 days are retained.
# ══════════════════════════════════════════════════════════════════════════════

def init_db():
    """Create the ticks table and index if they do not exist yet."""
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS ticks (
            id                    INTEGER PRIMARY KEY AUTOINCREMENT,
            datetime              TEXT,
            stock_symbol          TEXT,
            price                 REAL,
            volume                INTEGER,
            session_open          REAL,
            session_high          REAL,
            session_low           REAL,
            prev_close            REAL,
            pct_change_from_open  REAL,
            vwap                  REAL,
            rsi                   REAL,
            ema_9                 REAL,
            ema_21                REAL,
            is_anomaly            INTEGER,
            rsi_vote              INTEGER,
            vwap_vote             INTEGER,
            ema_vote              INTEGER,
            pct_vote              INTEGER,
            signal_score          INTEGER,
            recommendation        TEXT,
            confidence_pct        REAL
        )
    """)
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_symbol_dt ON ticks (stock_symbol, datetime)"
    )
    conn.commit()
    conn.close()

def cleanup_old_rows():
    """Delete ticks older than DB_RETENTION_DAYS — runs once per cycle."""
    cutoff  = (datetime.now(MARKET_TZ) - timedelta(days=DB_RETENTION_DAYS)).isoformat()
    conn    = sqlite3.connect(DB_PATH)
    deleted = conn.execute("DELETE FROM ticks WHERE datetime < ?", (cutoff,)).rowcount
    conn.commit()
    conn.close()
    if deleted:
        print(f"  [DB] Removed {deleted} rows older than {DB_RETENTION_DAYS} days")

def save_tick(payload: dict):
    """Insert one processed tick into the local database."""
    conn = sqlite3.connect(DB_PATH)
    cols = list(payload.keys())
    conn.execute(
        f"INSERT INTO ticks ({','.join(cols)}) VALUES ({','.join('?' * len(cols))})",
        [payload[c] for c in cols]
    )
    conn.commit()
    conn.close()

def signal_hit_rate(symbol: str, current_score: int) -> dict:
    """
    Historical signal probability estimator.
    Finds past ticks where signal_score was within 1 point of the
    current score, then checks whether price rose within
    BACKTEST_LOOKBACK_MIN minutes afterward.

    This is NOT a backtest — it is a pattern frequency estimator.
    It answers: "When this signal appeared before, how often did
    price rise in the next 15 minutes?"

    Returns:
        probability_up  — % of past instances where price rose
        sample_size     — how many past instances were found
        basis           — 'historical_pattern' | 'insufficient_history'
    """
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        """
        SELECT datetime, price, signal_score
        FROM   ticks
        WHERE  stock_symbol = ?
        ORDER  BY datetime ASC
        """,
        (symbol,)
    ).fetchall()
    conn.close()

    if len(rows) < 10:
        return {"probability_up": None, "sample_size": 0, "basis": "insufficient_history"}

    df = pd.DataFrame(rows, columns=["datetime", "price", "signal_score"])
    df["datetime"] = pd.to_datetime(df["datetime"])

    similar = df[df["signal_score"].apply(lambda s: abs(s - current_score) <= 1)]

    outcomes = []
    for _, row in similar.iterrows():
        future_cutoff = row["datetime"] + timedelta(minutes=BACKTEST_LOOKBACK_MIN)
        future_rows   = df[
            (df["datetime"] > row["datetime"]) &
            (df["datetime"] <= future_cutoff)
        ]
        if not future_rows.empty:
            outcomes.append(1 if future_rows.iloc[-1]["price"] > row["price"] else 0)

    if not outcomes:
        return {"probability_up": None, "sample_size": 0, "basis": "insufficient_history"}

    prob_up = safe_float((sum(outcomes) / len(outcomes)) * 100, 1)
    return {"probability_up": prob_up, "sample_size": len(outcomes), "basis": "historical_pattern"}

# ══════════════════════════════════════════════════════════════════════════════
#  HELPERS
# ══════════════════════════════════════════════════════════════════════════════

def now_ist() -> str:
    return datetime.now(MARKET_TZ).isoformat()

def safe_float(val, decimals: int = 2):
    try:
        return round(float(val), decimals)
    except Exception:
        return None

def is_market_open() -> bool:
    now     = datetime.now(MARKET_TZ)
    if now.weekday() >= 5:                          # Saturday / Sunday
        return False
    open_t  = now.replace(hour=MARKET_OPEN[0],  minute=MARKET_OPEN[1],  second=0, microsecond=0)
    close_t = now.replace(hour=MARKET_CLOSE[0], minute=MARKET_CLOSE[1], second=0, microsecond=0)
    return open_t <= now <= close_t

# ══════════════════════════════════════════════════════════════════════════════
#  YFINANCE DATA FETCHERS
# ══════════════════════════════════════════════════════════════════════════════

def fetch_quote(symbol: str) -> dict | None:
    """
    Real-time quote using yfinance fast_info.
    Returns current price, session open/high/low, and previous close.
    No API key required — uses Yahoo Finance.
    """
    try:
        ticker = yf.Ticker(symbol)
        info   = ticker.fast_info
        price  = safe_float(info.last_price)
        if not price or price <= 0:
            return None
        return {
            "price"      : price,
            "open"       : safe_float(info.open),
            "high"       : safe_float(info.day_high),
            "low"        : safe_float(info.day_low),
            "prev_close" : safe_float(info.previous_close),
        }
    except Exception as e:
        print(f"  [YFINANCE ERROR] quote {symbol}: {e}")
        return None

def fetch_candles(symbol: str) -> tuple:
    """
    Last 1 day of 1-minute OHLCV candles via yfinance.
    Returns a list of closing prices and the latest volume figure.
    Used for RSI, EMA calculations.
    """
    try:
        ticker = yf.Ticker(symbol)
        hist   = ticker.history(period="1d", interval="1m")
        if hist.empty:
            return [], 0
        closes = [safe_float(c) for c in hist["Close"].tolist() if c]
        volume = int(hist["Volume"].iloc[-1]) if not hist["Volume"].empty else 0
        return closes, volume
    except Exception as e:
        print(f"  [YFINANCE ERROR] candles {symbol}: {e}")
        return [], 0

# ══════════════════════════════════════════════════════════════════════════════
#  DATA CLEANING
# ══════════════════════════════════════════════════════════════════════════════

def is_valid_tick(price, volume) -> bool:
    """
    Reject ticks with zero/None price or negative volume.
    These indicate a bad API response, not real market data.
    """
    if price is None or price <= 0:
        return False
    if volume is None or volume < 0:
        return False
    return True

# ══════════════════════════════════════════════════════════════════════════════
#  TECHNICAL INDICATORS
# ══════════════════════════════════════════════════════════════════════════════

def compute_rsi(prices: list, period: int = 14) -> float:
    """
    Relative Strength Index (RSI).
    WHY: Detects overbought (>70) or oversold (<30) momentum.
    A stock falling sharply into oversold territory often bounces back,
    making RSI a useful early reversal signal.
    Returns 50 (neutral) when not enough price history exists yet.
    """
    if len(prices) < period + 1:
        return 50.0
    series = pd.Series(prices)
    delta  = series.diff().dropna()
    gain   = delta.clip(lower=0).rolling(period).mean().iloc[-1]
    loss   = (-delta.clip(upper=0)).rolling(period).mean().iloc[-1]
    if loss == 0:
        return 100.0
    return safe_float(100 - (100 / (1 + gain / loss)))

def compute_ema(prices: list, span: int) -> float:
    """
    Exponential Moving Average.
    WHY: EMA gives more weight to recent prices than a simple average,
    making it more responsive to emerging trends. When EMA-9 crosses
    above EMA-21, it signals upward momentum — a widely used trend
    entry signal in technical analysis.
    """
    if not prices:
        return None
    if len(prices) < span:
        return safe_float(prices[-1])
    return safe_float(
        pd.Series(prices).ewm(span=span, adjust=False).mean().iloc[-1]
    )

def update_vwap(symbol: str, price: float, volume: int) -> float:
    """
    Volume Weighted Average Price accumulated across the session.
    WHY: VWAP compares the current price against today's average
    traded price, weighted by volume. Institutional traders use VWAP
    as a benchmark — price below VWAP suggests the stock is trading
    cheaply relative to where most volume occurred today (bullish).
    """
    if symbol not in vwap_state:
        vwap_state[symbol] = {"cum_tp_vol": 0.0, "cum_vol": 0}
    vwap_state[symbol]["cum_tp_vol"] += price * volume
    vwap_state[symbol]["cum_vol"]    += volume
    cum_vol = vwap_state[symbol]["cum_vol"]
    return safe_float(vwap_state[symbol]["cum_tp_vol"] / cum_vol) if cum_vol else price

def detect_anomaly(symbol: str, price: float) -> bool:
    """
    Flags a tick as unusual if price is more than 2 standard
    deviations from the rolling mean of the last 20 ticks.
    WHY: Sudden price spikes may indicate breaking news, a data error,
    or a liquidity event. Flagging them separately prevents the signal
    engine from making decisions based on potentially unreliable data.
    """
    hist = price_history.setdefault(symbol, [])
    hist.append(price)
    price_history[symbol] = hist[-ANOMALY_WINDOW:]
    if len(price_history[symbol]) < 5:
        return False
    s   = pd.Series(price_history[symbol])
    std = s.std()
    return False if std == 0 else abs(price - s.mean()) > 2 * std

# ══════════════════════════════════════════════════════════════════════════════
#  SIGNAL ENGINE — 4-vote system → BUY / SELL / HOLD
# ══════════════════════════════════════════════════════════════════════════════

def compute_signal(rsi, price, vwap, ema_9, ema_21, pct_change) -> dict:
    """
    4-vote rule-based signal engine.
    WHY a voting system: instead of relying on a single indicator
    (which frequently gives false signals), four independent indicators
    each cast a vote. A recommendation only fires when at least 3 of 4
    agree — reducing noise and increasing signal reliability.

    Votes summed into score from -4 to +4:
        >= +3  →  BUY   (3 or 4 of 4 indicators agree bullish)
        <= -3  →  SELL  (3 or 4 of 4 indicators agree bearish)
        else   →  HOLD  (indicators mixed or weak)

    Confidence % = |score| / 4 x 100
    """
    # RSI vote — detects overbought/oversold momentum
    rsi_vote  = (1 if rsi < 30 else -1 if rsi > 70 else 0)                      if rsi                else 0
    # VWAP vote — compares price against today's volume-weighted average
    vwap_vote = (1 if price < vwap else -1 if price > vwap * 1.005 else 0)      if vwap               else 0
    # EMA crossover vote — measures short-term trend direction
    ema_vote  = (1 if ema_9 > ema_21 else -1 if ema_9 < ema_21 else 0)          if (ema_9 and ema_21) else 0
    # % change from open vote — captures intraday directional momentum
    pct_vote  = (1 if pct_change > 0.5 else -1 if pct_change < -0.5 else 0)     if pct_change is not None else 0

    score          = rsi_vote + vwap_vote + ema_vote + pct_vote
    recommendation = "BUY" if score >= 3 else "SELL" if score <= -3 else "HOLD"
    confidence_pct = safe_float((abs(score) / 4) * 100, 1)

    return {
        "rsi_vote"      : rsi_vote,
        "vwap_vote"     : vwap_vote,
        "ema_vote"      : ema_vote,
        "pct_vote"      : pct_vote,
        "signal_score"  : score,
        "recommendation": recommendation,
        "confidence_pct": confidence_pct,
    }

# ══════════════════════════════════════════════════════════════════════════════
#  CORE — PROCESS ONE STOCK (runs in parallel for all 15 symbols)
# ══════════════════════════════════════════════════════════════════════════════

def process_stock(symbol: str) -> dict | None:
    # Stagger requests to avoid Yahoo Finance rate limiting
    time.sleep(STAGGER_SLEEP)
    try:
        # Step 1 — real-time quote
        quote = fetch_quote(symbol)
        if not quote:
            print(f"  [NO QUOTE] {symbol}")
            return None

        price = quote["price"]

        # Step 2 — 1-min candles for indicators
        closes, volume = fetch_candles(symbol)
        if not closes:
            closes = [price]

        # Step 3 — data cleaning
        if not is_valid_tick(price, volume if volume else 1):
            print(f"  [BAD TICK] {symbol} — price={price} volume={volume}")
            return None

        # Step 4 — session open tracking
        if symbol not in session_open:
            session_open[symbol] = quote["open"] or price
        open_price = session_open[symbol]
        pct_change = (
            safe_float(((price - open_price) / open_price) * 100, 3)
            if open_price else None
        )

        # Step 5 — technical indicators
        rsi    = compute_rsi(closes)
        ema_9  = compute_ema(closes, 9)
        ema_21 = compute_ema(closes, 21)
        vwap   = update_vwap(symbol, price, volume)

        # Step 6 — anomaly detection
        is_anomaly = detect_anomaly(symbol, price)

        # Step 7 — signal engine
        signal = compute_signal(rsi, price, vwap, ema_9, ema_21, pct_change)

        # Step 8 — build DB payload
        db_payload = {
            "datetime"            : now_ist(),
            "stock_symbol"        : symbol,
            "price"               : price,
            "volume"              : volume,
            "session_open"        : open_price,
            "session_high"        : quote["high"],
            "session_low"         : quote["low"],
            "prev_close"          : quote["prev_close"],
            "pct_change_from_open": pct_change,
            "vwap"                : vwap,
            "rsi"                 : rsi,
            "ema_9"               : ema_9,
            "ema_21"              : ema_21,
            "is_anomaly"          : int(is_anomaly),
            "rsi_vote"            : signal["rsi_vote"],
            "vwap_vote"           : signal["vwap_vote"],
            "ema_vote"            : signal["ema_vote"],
            "pct_vote"            : signal["pct_vote"],
            "signal_score"        : signal["signal_score"],
            "recommendation"      : signal["recommendation"],
            "confidence_pct"      : signal["confidence_pct"],
        }

        # Step 9 — calculate historical signal probability BEFORE saving
        # so today's observation doesn't contaminate its own probability estimate
        hit = signal_hit_rate(symbol, signal["signal_score"])

        # Step 10 — save tick to SQLite after probability is calculated
        save_tick(db_payload)

        # Step 11 — final Power BI payload (db payload + probability fields)
        payload = {
            **db_payload,
            "probability_up"    : hit["probability_up"],
            "sample_size"       : hit["sample_size"],
            "probability_basis" : hit["basis"],
        }

        prob_str = (
            f"{hit['probability_up']}% up (n={hit['sample_size']})"
            if hit["probability_up"] is not None
            else "building history..."
        )

        rec_icon = {"BUY": "✅", "SELL": "🔴", "HOLD": "⏸"}.get(signal["recommendation"], "")
        print(
            f"  {rec_icon} {symbol:<16} | "
            f"₹{price:<10} | "
            f"RSI {rsi:<6} | "
            f"VWAP ₹{vwap:<10} | "
            f"{signal['recommendation']} "
            f"(score {signal['signal_score']:+d}, conf {signal['confidence_pct']}%) | "
            f"prob: {prob_str}"
            + (" ⚠ ANOMALY" if is_anomaly else "")
        )
        return payload

    except Exception as e:
        print(f"  [ERROR] {symbol}: {e}")
        return None

# ══════════════════════════════════════════════════════════════════════════════
#  POWER BI PUSH — with retry and exponential backoff
# ══════════════════════════════════════════════════════════════════════════════

def push_to_power_bi(payload: dict) -> bool:
    """POST one stock payload to Power BI. Retries with exponential backoff."""
    if not POWER_BI_URL:
        print("  [POWER BI SKIPPED] Set POWER_BI_URL in your environment to enable publishing.")
        return False

    for attempt in range(1, RETRY_LIMIT + 1):
        try:
            r = requests.post(POWER_BI_URL, json=[payload], timeout=10)
            r.raise_for_status()
            return True
        except requests.exceptions.RequestException as e:
            print(f"  [PUSH FAIL] Attempt {attempt}/{RETRY_LIMIT}: {e}")
            if attempt < RETRY_LIMIT:
                time.sleep(2 ** attempt)
    return False

# ══════════════════════════════════════════════════════════════════════════════
#  MAIN LOOP
# ══════════════════════════════════════════════════════════════════════════════

def main():
    init_db()

    print("=" * 64)
    print("  NSE Real-Time Stock Tracker")
    print("  Data source: Yahoo Finance via yfinance (no API key)")
    print("  Tracking top 15 NSE stocks by market cap")
    print("  Market hours: 9:15 AM - 3:30 PM IST, Monday - Friday")
    print("  SQLite: 7-day rolling history for signal hit rate")
    print()
    print("  DISCLAIMER: Recommendations and probabilities are")
    print("  rule-based signals for demonstration only.")
    print("  Not financial advice.")
    print("=" * 64)

    # Run historical strategy evaluation once at startup
    run_backtest()

    print("  Starting live engine ...")

    cycle = 0
    while True:

        # Wait if market is closed
        if not is_market_open():
            print(f"\n  Market closed ({now_ist()}). Checking again in {IDLE_SLEEP}s ...")
            time.sleep(IDLE_SLEEP)
            continue

        cycle += 1
        print(f"\n{'─' * 64}")
        print(f"  Cycle #{cycle}  |  {now_ist()}")
        print(f"{'─' * 64}")

        cleanup_old_rows()

        results   = []
        push_ok   = 0
        push_fail = 0

        # Fetch all 15 stocks in parallel
        # MAX_WORKERS=3 keeps Yahoo Finance from rate-limiting
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {
                executor.submit(process_stock, sym): sym
                for sym in STOCK_SYMBOLS
            }
            for future in as_completed(futures):
                result = future.result()
                if result:
                    results.append(result)

        # Push each result to Power BI
        for payload in results:
            if push_to_power_bi(payload):
                push_ok += 1
            else:
                push_fail += 1

        buys  = sum(1 for r in results if r["recommendation"] == "BUY")
        sells = sum(1 for r in results if r["recommendation"] == "SELL")
        holds = sum(1 for r in results if r["recommendation"] == "HOLD")

        print(f"\n  Cycle #{cycle} complete")
        print(f"  Market signal  ->  BUY: {buys}  SELL: {sells}  HOLD: {holds}")
        print(f"  Power BI push  ->  OK: {push_ok}  FAILED: {push_fail}")
        print(f"  Next cycle in {CYCLE_SLEEP}s ...\n")

        time.sleep(CYCLE_SLEEP)


# ══════════════════════════════════════════════════════════════════════════════
#  BACKTESTER — simple historical strategy evaluation
#  WHY: Validates whether the 4-vote signal engine would have been
#  profitable on 1 year of real NSE data. Downloads daily candles,
#  replays signals chronologically, simulates trades with a fixed
#  stop loss (3%) and take profit (6%), and reports key metrics.
#  Nothing is stored to disk — all runs in memory and exits.
# ══════════════════════════════════════════════════════════════════════════════

BT_INITIAL_CAPITAL = 100_000   # Rs. 1 lakh per stock
BT_STOP_LOSS       = 0.03      # 3% stop loss
BT_TAKE_PROFIT     = 0.06      # 6% take profit

def bt_add_indicators(df: pd.DataFrame) -> pd.DataFrame:
    """Compute RSI, EMA-9/21, VWAP and % from open on daily candles."""
    delta      = df["Close"].diff()
    gain       = delta.clip(lower=0).rolling(14).mean()
    loss       = (-delta.clip(upper=0)).rolling(14).mean()
    df["rsi"]  = 100 - 100 / (1 + gain / loss.replace(0, float("inf")))
    df["ema_9"]  = df["Close"].ewm(span=9,  adjust=False).mean()
    df["ema_21"] = df["Close"].ewm(span=21, adjust=False).mean()
    df["vwap"]   = (df["Close"] * df["Volume"]).cumsum() / df["Volume"].cumsum()
    df["pct"]    = (df["Close"] - df["Open"]) / df["Open"] * 100
    return df.dropna()

def bt_get_recommendation(row) -> str:
    """
    Calls the shared compute_signal() so the backtester uses
    exactly the same logic as the live engine — no duplication,
    no risk of the two drifting apart if thresholds are changed.
    """
    result = compute_signal(
        rsi        = row.rsi,
        price      = row.Close,
        vwap       = row.vwap,
        ema_9      = row.ema_9,
        ema_21     = row.ema_21,
        pct_change = row.pct,
    )
    return result["recommendation"]

def bt_simulate(df: pd.DataFrame, symbol: str) -> dict:
    """
    Replay every daily candle in order.
    Enter on BUY, exit on SELL / stop loss / take profit.
    One position at a time. No short selling.
    """
    capital, pos, trades = BT_INITIAL_CAPITAL, None, []

    for _, row in df.reset_index().iterrows():
        price  = row["Close"]
        signal = bt_get_recommendation(row)
        date   = str(row.get("Date", row.name))[:10]

        if pos:
            reason = None
            if price <= pos["entry"] * (1 - BT_STOP_LOSS):    reason = "STOP_LOSS"
            elif price >= pos["entry"] * (1 + BT_TAKE_PROFIT): reason = "TAKE_PROFIT"
            elif signal == "SELL":                              reason = "SELL_SIGNAL"
            if reason:
                pnl     = pos["shares"] * price - pos["cost"]
                capital += pos["shares"] * price
                trades.append({
                    "entry_date" : pos["date"],   "exit_date": date,
                    "entry_price": pos["entry"],  "exit_price": price,
                    "pnl"        : safe_float(pnl),
                    "pnl_pct"    : safe_float(pnl / pos["cost"] * 100),
                    "exit_reason": reason,        "win": pnl > 0,
                })
                pos = None

        if pos is None and signal == "BUY" and capital > 0:
            shares = int(capital / price)
            if shares > 0:
                cost = shares * price; capital -= cost
                pos  = {"entry": price, "shares": shares, "cost": cost, "date": date}

    # Force-close any open position at end of period
    if pos:
        lp  = df.iloc[-1]["Close"]
        pnl = pos["shares"] * lp - pos["cost"]
        capital += pos["shares"] * lp
        trades.append({
            "entry_date": pos["date"],  "exit_date": "END",
            "entry_price": pos["entry"], "exit_price": safe_float(lp),
            "pnl": safe_float(pnl), "pnl_pct": safe_float(pnl / pos["cost"] * 100),
            "exit_reason": "END_OF_PERIOD", "win": pnl > 0,
        })

    return {"symbol": symbol, "final_capital": capital, "trades": trades}

def run_backtest():
    """Download 1 year of daily data per stock, simulate trades, print results."""
    print("\n" + "=" * 60)
    print("  BACKTESTER  |  1 Year Daily  |  SL 3%  |  TP 6%")
    print("  Signal engine: same 4-vote system as live engine")
    print("  Capital per stock: Rs.1,00,000")
    print("=" * 60)

    total_invested, total_final, all_trades = 0, 0, 0

    for symbol in STOCK_SYMBOLS:
        print(f"  {symbol:<18}", end=" ", flush=True)
        try:
            raw = yf.download(symbol, period="1y", interval="1d",
                              progress=False, auto_adjust=True)
            if raw.empty or len(raw) < 20:
                print("skipped — insufficient data"); continue
            if isinstance(raw.columns, pd.MultiIndex):
                raw.columns = raw.columns.get_level_values(0)
            df  = bt_add_indicators(raw.reset_index().copy())
            if df.empty:
                print("skipped — indicator error"); continue

            res    = bt_simulate(df, symbol)
            fc     = res["final_capital"]
            trades = res["trades"]
            ret    = safe_float((fc - BT_INITIAL_CAPITAL) / BT_INITIAL_CAPITAL * 100)
            wins   = sum(1 for t in trades if t["win"])
            wr     = safe_float(wins / len(trades) * 100) if trades else None
            sl     = sum(1 for t in trades if t["exit_reason"] == "STOP_LOSS")
            tp     = sum(1 for t in trades if t["exit_reason"] == "TAKE_PROFIT")

            total_invested += BT_INITIAL_CAPITAL
            total_final    += fc
            all_trades     += len(trades)

            print(
                f"Return: {ret:>+7.2f}%  |  "
                f"Trades: {len(trades):>3}  |  "
                f"Win: {str(round(wr,1))+'%' if wr is not None else 'N/A':>6}  |  "
                f"SL: {sl}  TP: {tp}"
            )

        except Exception as e:
            print(f"error — {e}")

    if total_invested > 0:
        port_ret = (total_final - total_invested) / total_invested * 100
        print(f"\n{'─' * 60}")
        print(f"  Portfolio  |  Invested: ₹{total_invested:,.0f}  "
              f"Final: ₹{total_final:,.0f}  "
              f"Return: {port_ret:+.2f}%  "
              f"Total trades: {all_trades}")
        print(f"  DISCLAIMER: Past performance does not guarantee future results.")
        print(f"{'─' * 60}\n")


if __name__ == "__main__":
    main()
