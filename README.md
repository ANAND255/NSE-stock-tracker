# NSE Real-Time Stock Tracker

A Python-based market monitoring project that tracks 15 selected NSE-listed stocks, calculates technical indicators, generates rule-based BUY/SELL/HOLD signals, stores rolling tick history in SQLite, and can publish processed data to Power BI.

> **Disclaimer:** This is an educational software project. Its signals, confidence scores, historical pattern frequencies, and backtest outputs are not investment advice or guarantees of future performance.

## Features

- Fetches quote and one-minute candle data through `yfinance`.
- Tracks 15 NSE-listed symbols configured in `main.py`.
- Calculates RSI, EMA-9, EMA-21, and VWAP.
- Flags unusual price movements using a rolling-window standard-deviation rule.
- Combines four indicator votes into BUY, SELL, or HOLD signals.
- Stores processed ticks in SQLite and retains a rolling seven-day window.
- Estimates historical signal outcome frequency from previously stored observations.
- Includes a one-year daily-candle strategy simulation with configurable stop-loss and take-profit thresholds.
- Supports optional Power BI push integration through an environment variable.

## Project structure

```text
nse-realtime-stock-tracker/
├── main.py
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

## Requirements

- Python 3.10 or newer (the code uses modern type-hint syntax).
- Internet connection for Yahoo Finance data retrieval.
- Optional: a Power BI streaming/push dataset endpoint if you want dashboard integration.

## Setup

### 1. Clone the repository

```bash
git clone https://github.com/<YOUR-USERNAME>/nse-realtime-stock-tracker.git
cd nse-realtime-stock-tracker
```

### 2. Create and activate a virtual environment

**Windows (PowerShell):**

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

**macOS/Linux:**

```bash
python3 -m venv .venv
source .venv/bin/activate
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure optional Power BI integration

Copy `.env.example` to `.env` and set `POWER_BI_URL` to your own Power BI endpoint.

The application reads `POWER_BI_URL` from the process environment. It does not automatically load `.env`; either export the variable in your shell or install `python-dotenv` and add dotenv loading yourself.

**PowerShell:**

```powershell
$env:POWER_BI_URL = "YOUR_POWER_BI_PUSH_URL"
```

Do not commit real endpoint URLs, access keys, tokens, or credentials. Keep `.env` out of Git.

If `POWER_BI_URL` is not set, the application continues running and reports that Power BI publishing was skipped.

### 5. Run

```bash
python main.py
```

The script initializes `stock_data.db` in the current working directory, runs the historical strategy evaluation, and then enters the market-hours monitoring loop.

Stop the process with `Ctrl+C`.

## Configuration

Key settings are defined near the top of `main.py`, including:

- `STOCK_SYMBOLS`: tracked NSE ticker symbols.
- `MARKET_OPEN` / `MARKET_CLOSE`: market monitoring window in Asia/Kolkata time.
- `CYCLE_SLEEP`: delay between market polling cycles.
- `DB_RETENTION_DAYS`: SQLite history retention period.
- `ANOMALY_WINDOW`: rolling observations used for anomaly detection.
- `BT_STOP_LOSS` / `BT_TAKE_PROFIT`: backtest exit thresholds.
- `BT_INITIAL_CAPITAL`: starting capital simulated per stock.

## Important implementation notes

- Yahoo Finance data availability, timestamps, intraday coverage, and request limits are controlled by the upstream service; this project does not guarantee exchange-grade real-time data.
- The signal confidence percentage is a normalized vote-strength score, not a statistically calibrated probability.
- The `probability_up` field is a historical pattern frequency based on locally stored observations. It is not a predictive model or a validated probability forecast.
- The backtester is a simplified historical simulation. It does not model brokerage, taxes, slippage, market impact, or all execution constraints. Results can differ materially from live trading.
- The local SQLite database is generated at runtime and is intentionally excluded from version control.

## Data source

Market data is retrieved using the `yfinance` Python library from Yahoo Finance. Review Yahoo Finance's applicable terms and data-use restrictions before relying on or redistributing data.

## License

No license has been selected. Add a license file if you want to explicitly grant others permission to use, modify, and distribute this project.
