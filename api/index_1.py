import asyncio
import json
import logging
import pandas as pd
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

from analyzer import analyze_fund
from mfapi_client import fetch_nav_history

ROOT = Path(__file__).resolve().parent
CONFIG_PATH = ROOT / "config/config.json"
STATE_PATH = ROOT / "config/signal_history.json"
MAX_FUNDS = 15
BATCH_CONCURRENCY = 5
MFAPI_BASE_URL = "https://api.mfapi.in"

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")

app = FastAPI(title="Mutual Fund Trend API")

# Allow your frontend (React/Vue/HTML) to call this API
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Restrict to your frontend domain in production
    allow_methods=["*"],
    allow_headers=["*"],
)

# Simple in-memory cache for the ~37k scheme list (refreshes every 24h)
_funds_cache: dict = {"data": [], "expires_at": datetime.min}


# --- Helpers ---

def read_json(path: Path, default):
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else default


def write_json(path: Path, value):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(value, indent=2, ensure_ascii=False), encoding="utf-8")
    temp.replace(path)


def _parse_nav_date(date_str: str) -> Optional[datetime]:
    for fmt in ("%Y-%m-%d", "%d-%m-%Y"):
        try:
            return datetime.strptime(str(date_str).strip(), fmt)
        except ValueError:
            continue
    return None


def _extract_date_str(row) -> str:
    """Extracts a date string from a dict or pandas row/Series/index."""
    if isinstance(row, dict):
        return str(row.get("date", ""))
    if hasattr(row, "get"):
        for col in ("date", "nav_date", "Date"):
            val = row.get(col)
            if val is not None:
                return str(val)
    if hasattr(row, "name") and row.name is not None:
        return str(row.name)
    return ""


def _chronological_nav(nav):
    """Ensures NAV data (DataFrame or list of dicts) is ordered oldest -> newest while keeping dtypes/index."""
    if isinstance(nav, pd.DataFrame):
        if len(nav) < 2:
            return nav.copy()
        d_first = _parse_nav_date(_extract_date_str(nav.iloc[0]))
        d_last = _parse_nav_date(_extract_date_str(nav.iloc[-1]))
        if d_first and d_last and d_first > d_last:
            return nav.iloc[::-1]
        return nav

    if len(nav) < 2:
        return list(nav)
    d_first = _parse_nav_date(_extract_date_str(nav[0]))
    d_last = _parse_nav_date(_extract_date_str(nav[-1]))
    if d_first and d_last and d_first > d_last:
        return list(reversed(nav))
    return list(nav)


def _find_historical_trend_start(
    nav,
    current_signal: str,
    current_nav_date: str,
    max_lookback: int = 250,
) -> dict:
    """Walks backward through historical NAV slices to find when current_signal started."""
    ordered = _chronological_nav(nav)
    total = len(ordered)
    if total == 0 or current_signal == "INSUFFICIENT_DATA":
        return {
            "trend_started_on": current_nav_date,
            "trend_trading_days": 1,
            "trend_calendar_days": 0,
            "trend_lookback_capped": False,
        }

    earliest_idx = max(1, total - max_lookback)
    trend_start_date = current_nav_date
    trading_days = 1
    capped = True
    is_df = isinstance(ordered, pd.DataFrame)

    for end_idx in range(total - 1, earliest_idx - 1, -1):
        past_slice = ordered.iloc[:end_idx] if is_df else ordered[:end_idx]
        try:
            past_result = analyze_fund(past_slice)
        except Exception:
            # Stop walking back if a slice is too short for analyze_fund's window
            capped = False
            break
        if past_result.get("signal") != current_signal:
            capped = False
            break
        trend_start_date = str(past_result.get("nav_date", trend_start_date))
        trading_days += 1

    start_dt = _parse_nav_date(trend_start_date)
    end_dt = _parse_nav_date(current_nav_date)
    calendar_days = max(0, (end_dt - start_dt).days) if (start_dt and end_dt) else 0

    return {
        "trend_started_on": trend_start_date,
        "trend_trading_days": trading_days,
        "trend_calendar_days": calendar_days,
        "trend_lookback_capped": capped,
    }


def _evaluate_fund(code: str, expected: str, previous_signal: Optional[str]) -> tuple[dict, dict]:
    """Fetches NAV history, validates scheme name, analyzes trend, and finds trend start date."""
    meta, nav = fetch_nav_history(code)
    actual = meta.get("scheme_name", "")
    if actual.strip().lower() != expected.strip().lower():
        raise ValueError(f"Scheme mismatch: MFAPI returned '{actual}', expected '{expected}'")

    r = analyze_fund(nav)
    current_signal = r["signal"]
    current_nav_date = r["nav_date"]

    hist = _find_historical_trend_start(
        nav=nav,
        current_signal=current_signal,
        current_nav_date=current_nav_date,
        max_lookback=250,
    )

    prefix = "Since at least " if hist["trend_lookback_capped"] else "Started "
    duration_label = (
        f"{prefix}{hist['trend_started_on']} "
        f"({hist['trend_trading_days']} trading days / {hist['trend_calendar_days']} calendar days)"
    )

    is_correction = current_signal in ("CORRECTION_LEVEL_1", "CORRECTION_LEVEL_2")
    signal_changed = current_signal not in ("INSUFFICIENT_DATA", previous_signal)
    checked_at = datetime.now().isoformat(timespec="seconds")

    payload = {
        "scheme_code": code,
        "scheme_name": actual,
        "nav_date": current_nav_date,
        "analysis_period": {
            "start_date": r["analysis_start_date"],
            "end_date": r["analysis_end_date"],
            "observations": r["analysis_observations"],
        },
        "latest_nav": round(r["latest_nav"], 5),
        "signal": current_signal,
        "signal_label": r["signal_label"],
        "trend_started_on": hist["trend_started_on"],
        "trend_trading_days": hist["trend_trading_days"],
        "trend_calendar_days": hist["trend_calendar_days"],
        "trend_duration_label": duration_label,
        "trend_lookback_capped": hist["trend_lookback_capped"],
        "reason": r["reason"],
        "is_correction": is_correction,
        "signal_changed": signal_changed,
        "previous_signal": previous_signal,
        "metrics": {
            "drawdown_pct": round(r["drawdown_pct"], 2),
            "correction_level_1": round(r["correction_level_1"], 2),
            "correction_level_2": round(r["correction_level_2"], 2),
            "return_20d_pct": round(r["return_20d_pct"], 2),
            "sma_50": round(r["sma_50"], 5),
            "sma_200": round(r["sma_200"], 5),
        },
        "last_checked": checked_at,
    }
    state_entry = {
        "last_signal": current_signal,
        "trend_started_on": hist["trend_started_on"],
        "last_checked": checked_at,
        "last_nav_date": current_nav_date,
    }
    return payload, state_entry


# --- Request Models ---

class FundSelection(BaseModel):
    scheme_code: str
    scheme_name: str


# --- Endpoints ---

@app.get("/api/funds/available")
async def get_available_funds(q: Optional[str] = Query(default=None, description="Optional search filter")):
    """Returns the full MFAPI scheme list (cached for 24 hours) with optional search."""
    now = datetime.now()
    if not _funds_cache["data"] or now >= _funds_cache["expires_at"]:
        url = f"{MFAPI_BASE_URL}/mf?limit=100000&offset=0"
        async with httpx.AsyncClient(timeout=30.0) as client:
            resp = await client.get(url)
            if resp.status_code != 200:
                raise HTTPException(status_code=502, detail="Failed to fetch schemes from MFAPI")
            _funds_cache["data"] = resp.json()
            _funds_cache["expires_at"] = now + timedelta(hours=24)

    funds = _funds_cache["data"]
    if q:
        term = q.strip().lower()
        funds = [
            f for f in funds
            if term in str(f.get("schemeName", "")).lower() or term in str(f.get("schemeCode", ""))
        ]
    return {"count": len(funds), "funds": funds}


@app.get("/api/watchlist")
def get_watchlist():
    """Returns the user's selected mutual funds (empty list triggers onboarding prompt)."""
    config = read_json(CONFIG_PATH, {"funds": []})
    funds = config.get("funds", [])
    return {
        "funds": funds,
        "count": len(funds),
        "max_limit": MAX_FUNDS,
        "needs_setup": len(funds) == 0,
    }


@app.post("/api/watchlist", status_code=201)
def add_to_watchlist(fund: FundSelection):
    """Adds a mutual fund to the watchlist, enforcing the 15-fund cap."""
    config = read_json(CONFIG_PATH, {"funds": []})
    funds = config.get("funds", [])

    if any(str(f["scheme_code"]) == str(fund.scheme_code) for f in funds):
        raise HTTPException(status_code=409, detail="Mutual fund is already in your watchlist.")

    if len(funds) >= MAX_FUNDS:
        raise HTTPException(
            status_code=400,
            detail=f"Limit reached: you can select at most {MAX_FUNDS} mutual funds.",
        )

    funds.append({"scheme_code": str(fund.scheme_code), "scheme_name": fund.scheme_name})
    config["funds"] = funds
    write_json(CONFIG_PATH, config)
    return {"message": "Fund added", "count": len(funds), "funds": funds}


@app.delete("/api/watchlist/{scheme_code}")
def remove_from_watchlist(scheme_code: str):
    """Removes a mutual fund from the watchlist."""
    config = read_json(CONFIG_PATH, {"funds": []})
    funds = config.get("funds", [])
    updated = [f for f in funds if str(f["scheme_code"]) != str(scheme_code)]

    if len(updated) == len(funds):
        raise HTTPException(status_code=404, detail="Mutual fund not found in watchlist.")

    config["funds"] = updated
    write_json(CONFIG_PATH, config)
    return {"message": "Fund removed", "count": len(updated), "funds": updated}


@app.post("/api/funds/trend")
def analyze_fund_trend(fund: FundSelection):
    """Validates the scheme and runs trend analysis on demand for a single fund."""
    code = str(fund.scheme_code)
    expected = fund.scheme_name
    state = read_json(STATE_PATH, {})
    previous = state.get(code, {}).get("last_signal")

    try:
        payload, state_entry = _evaluate_fund(code, expected, previous)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except Exception as exc:
        logging.exception("Trend analysis failed for scheme %s", code)
        raise HTTPException(status_code=502, detail=f"Could not analyze scheme {code}: {exc}")

    state[code] = state_entry
    write_json(STATE_PATH, state)

    return {
        **payload,
        "disclaimer": "Research alert only; not a guaranteed market bottom or investment instruction.",
    }


@app.get("/api/watchlist/trends")
async def analyze_watchlist_trends():
    """Analyzes all mutual funds in the watchlist concurrently in a single call."""
    config = read_json(CONFIG_PATH, {"funds": []})
    funds = config.get("funds", [])
    if not funds:
        return {"count": 0, "results": [], "errors": []}

    state = read_json(STATE_PATH, {})
    semaphore = asyncio.Semaphore(BATCH_CONCURRENCY)

    async def process_one(fund: dict):
        code = str(fund["scheme_code"])
        expected = fund["scheme_name"]
        previous = state.get(code, {}).get("last_signal")
        async with semaphore:
            try:
                payload, state_entry = await asyncio.to_thread(
                    _evaluate_fund, code, expected, previous
                )
                return {"ok": True, "code": code, "payload": payload, "state": state_entry}
            except Exception as exc:
                logging.exception("Batch analysis failed for scheme %s", code)
                return {
                    "ok": False,
                    "code": code,
                    "scheme_name": expected,
                    "error": str(exc),
                }

    outcomes = await asyncio.gather(*(process_one(f) for f in funds))

    results, errors = [], []
    for item in outcomes:
        if item["ok"]:
            results.append(item["payload"])
            state[item["code"]] = item["state"]
        else:
            errors.append({
                "scheme_code": item["code"],
                "scheme_name": item["scheme_name"],
                "error": item["error"],
            })

    write_json(STATE_PATH, state)

    return {
        "count": len(results),
        "failed": len(errors),
        "results": results,
        "errors": errors,
        "disclaimer": "Research alert only; not a guaranteed market bottom or investment instruction.",
    }