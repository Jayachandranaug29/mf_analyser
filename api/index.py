import asyncio
import logging
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional

import httpx
import pandas as pd
import psycopg2
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from psycopg2.extras import RealDictCursor
from pydantic import BaseModel

# Ensure local modules (analyzer.py, mfapi_client.py) are importable from root or api/
ROOT = Path(__file__).resolve().parent
PARENT_ROOT = ROOT.parent
for p in (str(ROOT), str(PARENT_ROOT)):
    if p not in sys.path:
        sys.path.insert(0, p)

for env_file in (ROOT / ".env", PARENT_ROOT / ".env"):
    if env_file.exists():
        load_dotenv(env_file, override=False)

from analyzer import analyze_fund
from mfapi_client import fetch_nav_history

MAX_FUNDS = 15
BATCH_CONCURRENCY = 5
MFAPI_BASE_URL = "https://api.mfapi.in"

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")

app = FastAPI(title="Mutual Fund Trend API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Simple in-memory cache for the ~37k scheme list (refreshes every 24h)
_funds_cache: dict = {"data": [], "expires_at": datetime.min}
_db_initialized = False


# --- Database Helpers (Neon Postgres) ---

def _get_database_url() -> str:
    url = (
        os.environ.get("DATABASE_URL")
        or os.environ.get("POSTGRES_URL")
        or os.environ.get("NEON_DATABASE_URL")
    )
    if not url:
        raise HTTPException(
            status_code=500,
            detail="DATABASE_URL is not configured.",
        )
    return url


def get_db_connection():
    return psycopg2.connect(_get_database_url(), cursor_factory=RealDictCursor)


def ensure_tables():
    global _db_initialized
    _get_database_url()
    if _db_initialized:
        return
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS watchlist (
                    scheme_code TEXT PRIMARY KEY,
                    scheme_name TEXT NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS signal_history (
                    scheme_code TEXT PRIMARY KEY,
                    last_signal TEXT,
                    trend_started_on TEXT,
                    last_checked TEXT,
                    last_nav_date TEXT
                );
            """)
        conn.commit()
    _db_initialized = True


def db_get_watchlist() -> list[dict]:
    ensure_tables()
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT scheme_code, scheme_name FROM watchlist ORDER BY created_at ASC;")
            return [dict(row) for row in cur.fetchall()]


def db_add_fund(scheme_code: str, scheme_name: str) -> list[dict]:
    code = str(scheme_code).strip()
    name = str(scheme_name).strip()
    ensure_tables()
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM watchlist WHERE scheme_code = %s;", (code,))
            if cur.fetchone():
                raise HTTPException(status_code=409, detail="Mutual fund is already in your watchlist.")

            cur.execute("SELECT COUNT(*) AS count FROM watchlist;")
            if cur.fetchone()["count"] >= MAX_FUNDS:
                raise HTTPException(
                    status_code=400,
                    detail=f"Limit reached: you can select at most {MAX_FUNDS} mutual funds.",
                )

            cur.execute(
                "INSERT INTO watchlist (scheme_code, scheme_name) VALUES (%s, %s);",
                (code, name),
            )
        conn.commit()
    return db_get_watchlist()


def db_remove_fund(scheme_code: str) -> list[dict]:
    code = str(scheme_code).strip()
    ensure_tables()
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM watchlist WHERE scheme_code = %s;", (code,))
            if cur.rowcount == 0:
                raise HTTPException(status_code=404, detail="Mutual fund not found in watchlist.")
            cur.execute("DELETE FROM signal_history WHERE scheme_code = %s;", (code,))
        conn.commit()
    return db_get_watchlist()


def db_get_signal_history() -> dict:
    ensure_tables()
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM signal_history;")
            rows = cur.fetchall()
    return {
        row["scheme_code"]: {
            "last_signal": row["last_signal"],
            "trend_started_on": row["trend_started_on"],
            "last_checked": row["last_checked"],
            "last_nav_date": row["last_nav_date"],
        }
        for row in rows
    }


def db_upsert_signal_history(entries: dict[str, dict]):
    if not entries:
        return
    ensure_tables()
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            for code, entry in entries.items():
                cur.execute(
                    """
                    INSERT INTO signal_history (
                        scheme_code, last_signal, trend_started_on, last_checked, last_nav_date
                    )
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (scheme_code) DO UPDATE SET
                        last_signal = EXCLUDED.last_signal,
                        trend_started_on = EXCLUDED.trend_started_on,
                        last_checked = EXCLUDED.last_checked,
                        last_nav_date = EXCLUDED.last_nav_date;
                    """,
                    (
                        code,
                        entry.get("last_signal"),
                        entry.get("trend_started_on"),
                        entry.get("last_checked"),
                        entry.get("last_nav_date"),
                    ),
                )
        conn.commit()


# --- Trend Analysis Helpers ---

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
    funds = db_get_watchlist()
    return {
        "funds": funds,
        "count": len(funds),
        "max_limit": MAX_FUNDS,
        "needs_setup": len(funds) == 0,
    }


@app.post("/api/watchlist", status_code=201)
def add_to_watchlist(fund: FundSelection):
    """Adds a mutual fund to the watchlist table, enforcing the 15-fund cap."""
    funds = db_add_fund(fund.scheme_code, fund.scheme_name)
    return {"message": "Fund added", "count": len(funds), "funds": funds}


@app.delete("/api/watchlist/{scheme_code}")
def remove_from_watchlist(scheme_code: str):
    """Removes a mutual fund from the watchlist table."""
    updated = db_remove_fund(scheme_code)
    return {"message": "Fund removed", "count": len(updated), "funds": updated}


@app.post("/api/funds/trend")
def analyze_fund_trend(fund: FundSelection):
    """Validates the scheme and runs trend analysis on demand for a single fund."""
    code = str(fund.scheme_code).strip()
    expected = fund.scheme_name
    state = db_get_signal_history()
    previous = state.get(code, {}).get("last_signal")

    try:
        payload, state_entry = _evaluate_fund(code, expected, previous)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except Exception as exc:
        logging.exception("Trend analysis failed for scheme %s", code)
        raise HTTPException(status_code=502, detail=f"Could not analyze scheme {code}: {exc}")

    db_upsert_signal_history({code: state_entry})

    return {
        **payload,
        "disclaimer": "Research alert only; not a guaranteed market bottom or investment instruction.",
    }


@app.get("/api/watchlist/trends")
async def analyze_watchlist_trends():
    """Analyzes all mutual funds in the watchlist concurrently in a single call."""
    funds = db_get_watchlist()
    if not funds:
        return {"count": 0, "failed": 0, "results": [], "errors": []}

    state = db_get_signal_history()
    semaphore = asyncio.Semaphore(BATCH_CONCURRENCY)

    async def process_one(fund: dict):
        code = str(fund["scheme_code"]).strip()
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

    results, errors, updates = [], [], {}
    for item in outcomes:
        if item["ok"]:
            results.append(item["payload"])
            updates[item["code"]] = item["state"]
        else:
            errors.append({
                "scheme_code": item["code"],
                "scheme_name": item["scheme_name"],
                "error": item["error"],
            })

    db_upsert_signal_history(updates)

    return {
        "count": len(results),
        "failed": len(errors),
        "results": results,
        "errors": errors,
        "disclaimer": "Research alert only; not a guaranteed market bottom or investment instruction.",
    }