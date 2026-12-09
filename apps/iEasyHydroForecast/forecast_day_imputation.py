"""Fill one missing final day of daily forcing for forecast consumers."""

import numpy as np
import pandas as pd


def final_forecast_day_updates(
    data: pd.DataFrame,
    forecast_dates: pd.DatetimeIndex,
    *,
    value_columns: list[str],
    required_columns: list[str],
) -> pd.DataFrame:
    """Return replacement rows for the final day of a complete daily forecast window.

    Required columns must cover every preceding day for a station. Optional
    columns, such as snow elevation bands, can be copied only when that column
    also covers every preceding day. Later usable data would make the gap
    interior, so that station is ineligible.
    """
    if len(forecast_dates) < 2:
        raise ValueError("Final-day forcing imputation requires at least two forecast dates")

    first_day, last_day = forecast_dates[[0, -1]]
    forecasts = data.loc[data["date"] >= first_day]
    rows = []
    for code, group in forecasts.groupby("code", sort=False):
        values = group.set_index("date")[value_columns].replace([np.inf, -np.inf], np.nan)
        has_later_data = values.loc[values.index > last_day].notna().any(axis=None)
        if not values.index.is_unique or has_later_data:
            continue

        window = values.reindex(forecast_dates)
        earlier_complete = window.iloc[:-1].notna().all()
        last_values = window.iloc[-1]
        fill = last_values.isna() & earlier_complete
        if not earlier_complete[required_columns].all() or not fill.any():
            continue

        updated = last_values.mask(fill, window.iloc[-2]).to_dict()
        rows.append({"code": code, "date": last_day, **updated})

    return pd.DataFrame(rows, columns=["code", "date", *value_columns])
