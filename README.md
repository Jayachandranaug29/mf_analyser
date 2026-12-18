# Mutual Fund Monitor V1

Daily MFAPI NAV monitor with Telegram notifications.

## Included funds
- 120716 — UTI Nifty 50 Index Fund - Direct Plan - Growth
- 120403 — Invesco India Mid Cap Fund - Direct Plan - Growth

## Setup (macOS / VS Code)

1. Unzip and open this folder in VS Code.
2. In the VS Code terminal:

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -r requirements.txt
cp .env.example .env
```

3. Edit `.env`; paste your BotFather token into `TELEGRAM_BOT_TOKEN`.
4. In Telegram, open your bot, press **Start**, and send `hello`.
5. Run:

```bash
python3 telegram_setup.py
```

6. Copy the printed personal chat ID into `TELEGRAM_CHAT_ID` in `.env`.
7. Test the connection:

```bash
python3 main.py --test-telegram
```

8. Run the monitor:

```bash
python3 main.py
```

## V1 analysis rules

- Each fund gets its own correction thresholds.
- Correction is measured against its rolling 252-NAV high.
- Every fund is analyzed using its latest five calendar years of NAV history; funds with less than five years of history use all available history.
- The 70th and 90th percentiles of that fund's rolling-252-observation drawdowns within that analysis window define its correction levels.
- A complete 252-observation lookback is required to calculate a rolling one-year high; early observations are excluded from correction-threshold calibration.
- Growth uses 20- and 60-observation returns plus 50- and 200-observation moving averages, calculated within the same five-year analysis window.
- Correction takes priority over growth.
- Telegram sends only when the signal changes; `signal_history.json` stores the previous signal.

These are initial heuristic rules, not validated optimal thresholds or guaranteed investment signals. We should backtest and tune them before using them to guide actual deployments. NAV data is daily, so this is not an intraday alert system. The program only sends alerts; it never places orders.

Keep `.env` private. Never paste your bot token into chat or commit it to Git.
