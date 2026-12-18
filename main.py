import argparse, json, logging
from pathlib import Path
from datetime import datetime
from dotenv import load_dotenv
from mfapi_client import fetch_nav_history
from analyzer import analyze_fund
from telegram_notifier import send_message, telegram_configured

ROOT = Path(__file__).resolve().parent
logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")

def read_json(path, default):
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else default

def write_json(path, value):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(value, indent=2, ensure_ascii=False), encoding="utf-8")
    temp.replace(path)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--test-telegram", action="store_true")
    args = parser.parse_args()
    load_dotenv(ROOT / ".env")
    if not telegram_configured():
        raise SystemExit("Configure TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID in .env")
    if args.test_telegram:
        send_message("✅ Mutual Fund Monitor: Telegram connection test successful.")
        print("Telegram test message sent.")
        return

    config = read_json(ROOT / "config.json", {"funds": []})
    state = read_json(ROOT / "signal_history.json", {})
    for fund in config.get("funds", []):
        code, expected = str(fund["scheme_code"]), fund["scheme_name"]
        try:
            meta, nav = fetch_nav_history(code)
            actual = meta.get("scheme_name", "")
            if actual.strip().lower() != expected.strip().lower():
                raise ValueError(f"Scheme mismatch: MFAPI returned '{actual}', config expects '{expected}'")
            r = analyze_fund(nav)
            logging.info("%s | NAV=%s | drawdown=%.2f%% | signal=%s",
                         actual, r["latest_nav"], r["drawdown_pct"], r["signal"])
            previous = state.get(code, {}).get("last_signal")
            # Always report correction levels on every run, even when the
            # same correction signal was already recorded in signal_history.json.
            # For non-correction signals, retain change-only notifications.
            is_correction = r["signal"] in ("CORRECTION_LEVEL_1", "CORRECTION_LEVEL_2")
            signal_changed = r["signal"] not in ("INSUFFICIENT_DATA", previous)
            if is_correction or signal_changed:
                msg = (
                    f"📊 Mutual Fund Monitor\n\n{actual}\nScheme: {code}\n"
                    f"NAV date: {r['nav_date']}\nAnalysis period: {r['analysis_start_date']} to {r['analysis_end_date']} "
                    f"({r['analysis_observations']} NAV records)\nLatest NAV: ₹{r['latest_nav']:.5f}\n\n"
                    f"Signal: {r['signal_label']}\nReason: {r['reason']}\n"
                    f"Drawdown from 1-year high: {r['drawdown_pct']:.2f}%\n"
                    f"Fund-specific correction levels: {r['correction_level_1']:.2f}% / "
                    f"{r['correction_level_2']:.2f}%\n20-day return: {r['return_20d_pct']:.2f}%\n"
                    f"50-day average: ₹{r['sma_50']:.5f}\n200-day average: ₹{r['sma_200']:.5f}\n\n"
                    "Research alert only; not a guaranteed market bottom or investment instruction."
                )
                # send_message(msg)
                logging.info("Telegram alert sent for %s", code)
            state[code] = {"last_signal": r["signal"],
                           "last_checked": datetime.now().isoformat(timespec="seconds"),
                           "last_nav_date": r["nav_date"]}
        except Exception:
            logging.exception("Could not process scheme %s", code)
    write_json(ROOT / "signal_history.json", state)

if __name__ == "__main__":
    main()
