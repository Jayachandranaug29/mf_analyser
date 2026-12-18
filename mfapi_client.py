import requests
import pandas as pd

def fetch_nav_history(scheme_code):
    response = requests.get(f"https://api.mfapi.in/mf/{scheme_code}", timeout=30)
    response.raise_for_status()
    payload = response.json()
    if payload.get("status") != "SUCCESS" or not payload.get("data"):
        raise ValueError(f"MFAPI returned no NAV history for {scheme_code}")
    df = pd.DataFrame(payload["data"])
    df["date"] = pd.to_datetime(df["date"], format="%d-%m-%Y", errors="coerce")
    df["nav"] = pd.to_numeric(df["nav"], errors="coerce")
    df = df.dropna(subset=["date", "nav"])
    df = df[df["nav"] > 0].sort_values("date").drop_duplicates("date").set_index("date")
    if df.empty:
        raise ValueError(f"No usable NAV records for {scheme_code}")
    return payload.get("meta", {}), df
