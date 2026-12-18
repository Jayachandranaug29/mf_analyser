import pandas as pd


def analyze_fund(nav_df):
    """Analyze one fund using only its latest five calendar years of NAV data.

    Funds with less than five years of history use all available history.
    A full 252-observation lookback is required to calculate 1-year highs,
    so the initial 252 observations are not included in correction calibration.
    """
    all_nav = nav_df["nav"].astype(float).sort_index()
    if all_nav.empty:
        raise ValueError("No NAV observations available.")

    latest_date = all_nav.index[-1]
    requested_start = latest_date - pd.DateOffset(years=5)
    nav = all_nav.loc[all_nav.index >= requested_start].copy()
    if len(nav) < 220:
        raise ValueError(
            f"Only {len(nav)} NAV records in the five-year analysis window; "
            "at least 220 are needed for V1 trend analysis."
        )

    # All indicators and thresholds are calculated from this five-year slice.
    # Require a complete 252-observation window for a genuine rolling 1-year high.
    high = nav.rolling(252, min_periods=252).max()
    drawdowns = (nav / high) - 1.0
    calibration = drawdowns.dropna().abs()
    if calibration.empty:
        raise ValueError("Not enough NAV history for a full 252-observation high calculation.")

    current_dd = float(drawdowns.iloc[-1])
    level1 = float(calibration.quantile(0.70))
    level2 = float(calibration.quantile(0.90))

    sma50 = nav.rolling(50).mean()
    sma200 = nav.rolling(200).mean()
    ret20 = float((nav.iloc[-1] / nav.iloc[-21] - 1) * 100)
    ret60 = float((nav.iloc[-1] / nav.iloc[-61] - 1) * 100)
    price = float(nav.iloc[-1])
    ma50 = float(sma50.iloc[-1])
    ma200 = float(sma200.iloc[-1])
    dd = abs(current_dd)

    if dd >= level2:
        signal, label = "CORRECTION_LEVEL_2", "Deep correction – review larger tranche"
        reason = "Drawdown is in the deepest 10% of this fund's observed rolling-1-year drawdowns in the five-year analysis window."
    elif dd >= level1:
        signal, label = "CORRECTION_LEVEL_1", "Correction – review first tranche"
        reason = "Drawdown is in a significant range of this fund's own rolling-1-year drawdowns in the five-year analysis window."
    elif price > ma50 > ma200 and ret20 > 0 and ret60 > 0:
        signal, label = "STRONG_GROWTH", "Strong growth trend – consider regular deployment"
        reason = "NAV is above its 50- and 200-day averages; 20- and 60-day returns are positive."
    elif price > ma50 and ret20 > 0:
        signal, label = "MODERATE_GROWTH", "Positive growth trend – consider gradual deployment"
        reason = "NAV is above its 50-day average and its 20-day return is positive."
    else:
        signal, label = "WAIT", "No clear opportunity – wait and monitor"
        reason = "Neither the fund-specific correction nor growth conditions are met."

    return {
        "signal": signal,
        "signal_label": label,
        "reason": reason,
        "latest_nav": price,
        "nav_date": latest_date.strftime("%d-%m-%Y"),
        "analysis_start_date": nav.index.min().strftime("%d-%m-%Y"),
        "analysis_end_date": latest_date.strftime("%d-%m-%Y"),
        "analysis_observations": int(len(nav)),
        "calibration_observations": int(len(calibration)),
        "drawdown_pct": current_dd * 100,
        "correction_level_1": level1 * 100,
        "correction_level_2": level2 * 100,
        "return_20d_pct": ret20,
        "return_60d_pct": ret60,
        "sma_50": ma50,
        "sma_200": ma200,
    }
