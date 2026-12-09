"""Translate Recap exports to the preprocessing module's daily forcing frames."""

import logging
import os
from datetime import date, timedelta
from time import sleep

import numpy as np
import pandas as pd
import requests
from dg_utils import reshape_snow_data
from recap_client import ApiClientConfig, ApiDataUnavailableError, ApiRequestError, RecapClient
from recap_client.provenance import drop_provenance

logger = logging.getLogger(__name__)

_RECAP_URL = "https://recap.ieasyhydro.org/sdk"
_WEATHER = {"P": ("total_precipitation", "tp"), "T": ("2m_temperature", "2t")}
_SNOW = {"SWE": "swe", "ROF": "rof"}
_MIN_WEATHER_LEAD_DAYS = 10
_MIN_SNOW_LEAD_DAYS = 8
_DAY_GRIDS = {tuple(range(0, 24 * 60, cadence * 60)) for cadence in (1, 3, 6)}
_RETRYABLE = (
    requests.exceptions.ConnectionError,
    requests.exceptions.ChunkedEncodingError,
    requests.exceptions.Timeout,
)


class RecapForcingError(RuntimeError):
    """A Recap export could not supply usable forcing."""


class _MissingExport(RecapForcingError):
    """The requested Recap export is not available."""


def use_recap_gateway() -> bool:
    """Use Recap by default for Kyrgyz Hydromet and allow a site override."""
    provider = os.getenv("SAPPHIRE_DG_PROVIDER", "").strip().lower()
    if not provider:
        organization = os.getenv("ieasyhydroforecast_organization", "").strip().lower()
        return organization == "kghm"
    if provider not in {"legacy", "recap"}:
        raise ValueError("SAPPHIRE_DG_PROVIDER must be 'recap' or 'legacy'")
    return provider == "recap"


def recap_snow_variables(variables: list[str]) -> list[str]:
    """Keep the configured Recap variables and the filenames consumers use."""
    canonical_names = {"SWE": "SWE", "ROF": "RoF"}
    requested = {value.strip().upper() for value in variables if value.strip()}
    unsupported = requested - canonical_names.keys() - {"HS"}
    if unsupported:
        raise ValueError(f"Unsupported Recap snow variables: {', '.join(sorted(unsupported))}")
    selected = [name for key, name in canonical_names.items() if key in requested]
    if not selected:
        raise ValueError("Recap snow needs SWE or RoF in ieasyhydroforecast_SNOW_VARS")
    if "HS" in requested:
        logger.info("Recap supplies SWE and runoff. Existing snow depth is retained.")
    return selected


def _download(export, label: str, **kwargs):
    # Recap attaches the authenticated URL and parameters to SDK errors.
    # Report the error category without forwarding the exception chain.
    for attempt in range(2):
        try:
            return export(**kwargs)
        except ApiDataUnavailableError:
            raise _MissingExport(f"Recap {label} is unavailable") from None
        except ApiRequestError as exc:
            raise RecapForcingError(f"Recap {label} failed (HTTP {exc.status_code})") from None
        except _RETRYABLE as exc:
            if attempt:
                raise RecapForcingError(f"Recap {label} failed ({type(exc).__name__})") from None
            logger.warning("Recap %s transport failed. Retrying once.", label)
            sleep(2)
        except requests.exceptions.RequestException as exc:
            raise RecapForcingError(f"Recap {label} failed ({type(exc).__name__})") from None


def _complete_days(raw: pd.DataFrame, *, accumulate: bool) -> pd.DataFrame:
    """Aggregate only complete UTC days and retain missing values per shape."""
    if not isinstance(raw.index, pd.DatetimeIndex):
        raise RecapForcingError("Recap export has no datetime index")
    values = drop_provenance(raw).copy()
    values.index = pd.to_datetime(values.index, utc=True).tz_convert(None)
    values.columns = values.columns.astype(str)
    if values.empty or values.index.hasnans or not values.index.is_unique:
        raise RecapForcingError("Recap export has empty or invalid timestamps")
    if not values.columns.is_unique:
        raise RecapForcingError("Recap export contains duplicate geometry names")

    values = values.sort_index().apply(pd.to_numeric, errors="coerce")
    day = values.index.normalize()
    minute = (values.index - day) // pd.Timedelta(minutes=1)
    full_days = (
        pd.Series(minute, index=day).groupby(level=0).agg(lambda hours: tuple(hours) in _DAY_GRIDS)
    )
    values = values.loc[day.isin(full_days.index[full_days])].replace([np.inf, -np.inf], np.nan)

    grouped = values.groupby(values.index.normalize())
    daily = grouped.sum(min_count=1) if accumulate else grouped.mean()
    daily = daily.where(grouped.count().eq(grouped.size(), axis=0)).dropna(how="all")
    daily.index.name = "date"
    if daily.empty:
        raise RecapForcingError("Recap export contains no complete UTC days")
    return daily


def _weather_frame(p_raw: pd.DataFrame, t_raw: pd.DataFrame) -> pd.DataFrame:
    p = _complete_days(p_raw, accumulate=True) * 1000
    t = _complete_days(t_raw, accumulate=False) - 273.15
    if set(p.columns) != set(t.columns):
        raise RecapForcingError("Recap precipitation and temperature cover different geometries")
    paired = (
        p.melt(ignore_index=False, var_name="code", value_name="P")
        .reset_index()
        .merge(
            t.melt(ignore_index=False, var_name="code", value_name="T").reset_index(),
            on=["date", "code"],
            validate="one_to_one",
        )
        .dropna(subset=["P", "T"])
    )
    if set(paired.code) != set(p.columns):
        raise RecapForcingError("A Recap weather geometry has no paired daily values")
    return paired


def _require_window(frame, grouping, start: date, end: date, label: str) -> None:
    dates = pd.date_range(start, end)
    recent = frame.loc[frame.date.isin(dates)]
    expected_groups = frame[grouping].drop_duplicates()
    covered = recent.groupby(grouping, sort=False).date.nunique()
    if len(covered) != len(expected_groups) or not covered.eq(len(dates)).all() or frame.empty:
        raise RecapForcingError(
            f"Recap {label} lacks complete daily forcing from {start} through {end}"
        )


class RecapGateway:
    """Fetch the daily inputs used by the existing calibration and API writers."""

    def __init__(self, api_key: str):
        host = os.getenv("SAPPHIRE_RECAP_DG_URL", _RECAP_URL).strip()
        if not host.startswith("https://"):
            raise ValueError("SAPPHIRE_RECAP_DG_URL must use HTTPS")
        self.client = RecapClient(ApiClientConfig(base_url=host, api_key=api_key, timeout_s=90))

    def operational_weather(self, hru: str, start: date, issue: date) -> pd.DataFrame:
        p, t = [
            _download(
                self.client.ecmwf.operational,
                f"operational weather {variable}",
                hru_code=hru,
                start_date=start,
                era5_variable_name=era5,
                ifs_variable_name=variable,
                forecast_run_date=issue,
                forecast_run_hour=0,
            )
            for era5, variable in _WEATHER.values()
        ]
        frame = _weather_frame(p, t)
        _require_window(
            frame,
            ["code"],
            issue - timedelta(days=1),
            issue + timedelta(days=_MIN_WEATHER_LEAD_DAYS),
            "operational weather",
        )
        return frame

    def weather_reanalysis(self, hru: str, start, end) -> pd.DataFrame:
        p, t = [
            _download(
                self.client.ecmwf.era5_land_reanalysis,
                f"ERA5-Land {variable}",
                hru_code=hru,
                variable=variable,
                start_date=start,
                end_date=end,
            )
            for variable, _ in _WEATHER.values()
        ]
        frame = _weather_frame(p, t)
        if frame.empty:
            raise RecapForcingError("Recap ERA5-Land exports have no common daily forcing")
        return frame

    def ensemble_weather(self, hru: str, issue: date, last_day: date) -> pd.DataFrame:
        members = []
        for member in range(1, 51):
            p, t = [
                _download(
                    self.client.ecmwf.ifs_forecast,
                    f"ensemble weather {variable}, member {member}",
                    hru_code=hru,
                    variable=variable,
                    run_date=issue,
                    run_hour=0,
                    ifs_type="pf",
                    member=member,
                )
                for _, variable in _WEATHER.values()
            ]
            frame = _weather_frame(p, t)
            _require_window(
                frame, ["code"], issue + timedelta(days=1), last_day, f"ensemble member {member}"
            )
            members.append(
                frame.loc[frame.date.le(pd.Timestamp(last_day))].assign(
                    name=frame["code"], code=hru, ensemble_member=member
                )
            )
        return pd.concat(members, ignore_index=True)

    def operational_snow(self, hru: str, variable: str, start: date, issue: date) -> pd.DataFrame:
        options = {
            "hru_code": hru,
            "variable": _SNOW[variable.upper()],
            "start_date": start,
            "allow_missing_data": True,
        }
        try:
            raw = _download(
                self.client.snow.operational,
                f"operational snow {variable}",
                forecast_run_date=issue,
                forecast_run_hour=0,
                **options,
            )
        except _MissingExport:
            logger.info("Today's 00Z Recap snow run is unavailable. Trying yesterday's 12Z run.")
            raw = _download(
                self.client.snow.operational,
                f"operational snow {variable}",
                forecast_run_date=issue - timedelta(days=1),
                forecast_run_hour=12,
                **options,
            )
        frame = self._snow_frame(raw, variable)
        usable = frame.dropna(subset=[variable])
        _require_window(
            usable,
            ["code"],
            issue - timedelta(days=1),
            issue + timedelta(days=_MIN_SNOW_LEAD_DAYS),
            f"operational snow {variable}",
        )
        if set(usable.code) != set(frame.code):
            raise RecapForcingError(f"Recap operational snow {variable} lacks usable basin values")
        return usable

    def snow_reanalysis(self, hru: str, variable: str, start, end) -> pd.DataFrame:
        raw = _download(
            self.client.snow.reanalysis,
            f"snow reanalysis {variable}",
            hru_code=hru,
            variable=_SNOW[variable.upper()],
            start_date=start,
            end_date=end,
            allow_missing_data=True,
        )
        frame = self._snow_frame(raw, variable).dropna(subset=[variable])
        if frame.empty:
            raise RecapForcingError(f"Recap snow reanalysis {variable} contains no basin values")
        return frame

    @staticmethod
    def _snow_frame(raw: pd.DataFrame, variable: str) -> pd.DataFrame:
        daily = _complete_days(raw, accumulate=variable.upper() == "ROF")
        return reshape_snow_data(daily.reset_index(), variable)
