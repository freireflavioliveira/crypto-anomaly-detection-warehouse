"""Smooth the baseline quartiles along the time of day (dbt Python model, runs inside Snowflake).

Reads int_baseline__slot (Q1, median and Q3 per symbol, metric, date and time slot) and smooths each day's
profile across its time slots with the method set in the dbt vars. The limits are computed afterwards, in SQL
(fct_metric_bands), from the smoothed quartiles, which keeps them always in the right order.

Parameters (dbt vars, passed through this model's config in _intermediate__models.yml):
    smoothing_method: none | moving_average | gaussian | savgol | lowess
    smoothing_window: neighbours on each side (moving_average, gaussian, savgol)
    lowess_frac:      share of the day used by each local fit (lowess)
"""
import numpy as np
from scipy.signal import savgol_filter
from statsmodels.nonparametric.smoothers_lowess import lowess

METHODS = ["none", "moving_average", "gaussian", "savgol", "lowess"]


def smooth_profile(profile, method, window, lowess_frac):
    """Smooth one day of values across its time slots, treating the day as circular (23:55 next to 00:00)."""
    if method == "none" or np.isnan(profile).any():
        return profile

    n = len(profile)
    pad = int(np.ceil(lowess_frac * n)) if method == "lowess" else window
    # Circular padding: copy the end of the day before the start, and the start after the end
    padded = np.concatenate([profile[-pad:], profile, profile[:pad]])

    if method == "moving_average":
        weights = np.ones(2 * window + 1)
        return np.convolve(padded, weights / weights.sum(), mode="valid")

    if method == "gaussian":
        offsets = np.arange(-window, window + 1)
        weights = np.exp(-0.5 * (offsets / max(window / 2, 1e-9)) ** 2)
        return np.convolve(padded, weights / weights.sum(), mode="valid")

    if method == "savgol":
        return savgol_filter(padded, window_length=2 * window + 1, polyorder=2)[pad:pad + n]

    if method == "lowess":
        x = np.arange(len(padded))
        frac = lowess_frac * n / len(padded)        # same neighbourhood size after padding
        return lowess(padded, x, frac=frac, it=3, return_sorted=False)[pad:pad + n]

    raise ValueError(f"Unknown smoothing method: {method}. Use one of {METHODS}")


def model(dbt, session):
    dbt.config(materialized="table", packages=["numpy", "pandas", "scipy", "statsmodels"])

    method = dbt.config.get("smoothing_method")
    window = int(dbt.config.get("smoothing_window"))
    lowess_frac = float(dbt.config.get("lowess_frac"))

    # Snowflake returns upper-case column names; work in lower case
    df = dbt.ref("int_baseline__slot").to_pandas()
    df.columns = [c.lower() for c in df.columns]
    df = df.sort_values(["symbol", "metric_name", "bucket_date", "time_of_day"]).reset_index(drop=True)

    # Smooth each day's profile (one group = one symbol, metric and date, ordered by time of day)
    day_groups = df.groupby(["symbol", "metric_name", "bucket_date"], sort=False)
    for col in ["q1", "median", "q3"]:
        df[col] = df[col].astype(float)
        df[col] = day_groups[col].transform(
            lambda s: smooth_profile(s.to_numpy(), method, window, lowess_frac)
        )

    # Safety after smoothing: Q3 never below Q1, median inside the box
    df["q3"] = np.maximum(df["q3"], df["q1"])
    df["median"] = df["median"].clip(lower=df["q1"], upper=df["q3"])
    df["smoothing_method"] = method

    # Upper-case names, so downstream SQL can use unquoted identifiers
    df.columns = [c.upper() for c in df.columns]
    return df
