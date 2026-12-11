"""Translate Recap exports to the preprocessing module's daily forcing frames."""

import logging
import os
from collections.abc import Callable, Sequence
from datetime import UTC, date, datetime, time, timedelta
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


class _InsufficientWeatherCoverage(RecapForcingError):
    """A well-formed control export does not cover the required days."""


class RecapWeatherUnavailable(RecapForcingError):
    """No allowed Recap control cycle covers the forecast issue."""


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

    daily = _aggregate_days(
        values.sort_index().apply(pd.to_numeric, errors="coerce"), accumulate=accumulate
    )
    if daily.empty:
        raise RecapForcingError("Recap export contains no complete UTC days")
    return daily


def _aggregate_days(values: pd.DataFrame, *, accumulate: bool) -> pd.DataFrame:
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
    return daily


def _weather_frame(p_raw: pd.DataFrame, t_raw: pd.DataFrame) -> pd.DataFrame:
    p = _complete_days(p_raw, accumulate=True) * 1000
    t = _complete_days(t_raw, accumulate=False) - 273.15
    if set(p.columns) != set(t.columns):
        raise RecapForcingError("Recap precipitation and temperature cover different geometries")
    paired = _pair_weather(p, t)
    if set(paired.code) != set(p.columns):
        raise RecapForcingError("A Recap weather geometry has no paired daily values")
    return paired


def _pair_weather(p: pd.DataFrame, t: pd.DataFrame) -> pd.DataFrame:
    return (
        p.melt(ignore_index=False, var_name="code", value_name="P")
        .reset_index()
        .merge(
            t.melt(ignore_index=False, var_name="code", value_name="T").reset_index(),
            on=["date", "code"],
            validate="one_to_one",
        )
        .dropna(subset=["P", "T"])
    )


def _control_values(raw: pd.DataFrame, fallback_cycle: datetime | None) -> pd.DataFrame:
    if not isinstance(raw, pd.DataFrame) or not isinstance(raw.index, pd.DatetimeIndex):
        raise RecapForcingError("Recap control weather has no datetime index")
    if raw.index.hasnans or not raw.index.is_unique or not raw.columns.is_unique:
        raise RecapForcingError("Recap control weather has invalid timestamps or duplicate columns")

    index = pd.to_datetime(raw.index, utc=True)
    if not index.equals(index.floor("h")):
        raise RecapForcingError("Recap control weather has timestamps outside the hourly grid")
    values = drop_provenance(raw)
    values.columns = values.columns.astype(str)
    if not len(values.columns) or not values.columns.is_unique:
        raise RecapForcingError("Recap control weather has missing or duplicate geometry names")

    if fallback_cycle is not None and not raw.empty:
        if not {"source", "source_run"} <= set(raw.columns):
            raise RecapForcingError("Recap fallback control weather has no cycle provenance")
        tail = raw.loc[index >= fallback_cycle, ["source", "source_run"]]
        if not tail["source"].eq("ifs").fillna(False).all():
            raise RecapForcingError("Recap fallback control weather has a non-IFS forecast source")
        for value in tail["source_run"].unique():
            try:
                source_cycle = pd.Timestamp(value)
            except (ValueError, TypeError, OverflowError):
                raise RecapForcingError(
                    "Recap fallback weather has invalid cycle provenance"
                ) from None
            if (
                pd.isna(source_cycle)
                or source_cycle.utcoffset() != timedelta(0)
                or source_cycle != fallback_cycle
            ):
                raise RecapForcingError("Recap fallback weather does not match the requested cycle")

    numeric = values.apply(pd.to_numeric, errors="coerce")
    if (numeric.isna() & values.notna()).any(axis=None):
        raise RecapForcingError("Recap control weather has nonnumeric geometry values")
    numeric.index = index.tz_convert(None)
    return numeric.sort_index()


def _covered_control_weather(
    p_values, t_values, issue, required_last_day, *, truncate_tail: bool
) -> pd.DataFrame:
    p = (_aggregate_days(p_values, accumulate=True) * 1000).replace([np.inf, -np.inf], np.nan)
    t = (_aggregate_days(t_values, accumulate=False) - 273.15).replace([np.inf, -np.inf], np.nan)
    dates = p.index.union(t.index)
    paired = p.reindex(dates).notna() & t.reindex(dates).notna()
    first_day = issue - timedelta(days=1)
    required = paired.reindex(pd.date_range(first_day, required_last_day), fill_value=False)
    if not required.all(axis=None):
        raise _InsufficientWeatherCoverage(
            f"Recap control weather lacks complete daily forcing from {first_day} through {required_last_day}"
        )

    if required_last_day == issue + timedelta(days=_MIN_WEATHER_LEAD_DAYS):
        final_day = pd.Timestamp(required_last_day) + pd.Timedelta(days=1)
        incomplete = ~paired.reindex([final_day], fill_value=False).iloc[0]
        for values in (p_values, t_values):
            later = values.loc[values.index >= final_day + pd.Timedelta(days=1), incomplete]
            if later.replace([np.inf, -np.inf], np.nan).notna().any(axis=None):
                raise _InsufficientWeatherCoverage(
                    f"Recap control weather has an interior gap on {final_day.date()}"
                )
    if truncate_tail:
        complete = paired.reindex(pd.date_range(first_day, dates.max()), fill_value=False).all(
            axis=1
        )
        last_day = complete.index[complete.cummin()][-1]
        p, t = p.loc[:last_day], t.loc[:last_day]
    return _pair_weather(p, t)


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

    def _export_operational_control(self, **kwargs) -> pd.DataFrame:
        try:
            return self.client.ecmwf.operational(**kwargs)
        except ApiDataUnavailableError as exc:
            # The SDK decides this exception type from the JSON body alone.
            if exc.status_code not in (400, 404):
                raise RecapForcingError(
                    f"Recap operational control download failed (HTTP {exc.status_code})"
                ) from None
            raise

    def select_operational_control_weather(
        self,
        control_hrus: Sequence[str],
        start: date,
        issue: date,
        *,
        required_last_day: date,
        load_previous_control_codes: Callable[[], dict[str, set[str]]] | None = None,
    ) -> dict[str, pd.DataFrame]:
        """Return daily weather for every HRU from one complete Recap cycle."""
        hrus = tuple(control_hrus)
        if not hrus or not all(hrus) or len(set(hrus)) != len(hrus):
            raise ValueError("Recap control weather requires distinct nonempty HRUs")
        yesterday = issue - timedelta(days=1)
        if start > yesterday or required_last_day < issue + timedelta(days=_MIN_WEATHER_LEAD_DAYS):
            raise ValueError("Invalid Recap control weather coverage window")

        expected_codes: dict[str, set[str]] = {hru: set() for hru in hrus}
        for run_date, run_hour in ((issue, 0), (yesterday, 12), (yesterday, 0)):
            cycle = datetime.combine(run_date, time(run_hour), tzinfo=UTC)
            fallback = run_date != issue
            frames = {}
            try:
                if fallback and load_previous_control_codes is not None:
                    for hru, codes in load_previous_control_codes().items():
                        expected_codes[hru].update(codes)
                    load_previous_control_codes = None
                for hru in hrus:
                    values = []
                    for era5, variable in _WEATHER.values():
                        raw = _download(
                            self._export_operational_control,
                            f"operational weather {variable}",
                            hru_code=hru,
                            start_date=start,
                            era5_variable_name=era5,
                            ifs_variable_name=variable,
                            forecast_run_date=run_date,
                            forecast_run_hour=run_hour,
                        )
                        numeric = _control_values(raw, cycle if fallback else None)
                        expected_codes[hru].update(numeric.columns)
                        values.append(numeric)
                    p_values, t_values = values
                    codes = set(p_values.columns)
                    if codes != set(t_values.columns):
                        raise RecapForcingError(
                            "Recap precipitation and temperature cover different geometries"
                        )
                    if not expected_codes[hru] <= codes:
                        raise _InsufficientWeatherCoverage(
                            "Recap control weather is missing previously observed geometries"
                        )
                    frames[hru] = _covered_control_weather(
                        p_values, t_values, issue, required_last_day, truncate_tail=fallback
                    )
            except (_MissingExport, _InsufficientWeatherCoverage) as exc:
                logger.info("Rejected Recap control cycle %s (%s)", cycle.isoformat(), exc)
                continue
            except RecapForcingError:
                raise
            except Exception as exc:
                raise RecapForcingError(
                    f"Recap control weather failed ({type(exc).__name__})"
                ) from None
            logger.info("Selected Recap control cycle %s for issue %s", cycle.isoformat(), issue)
            return frames

        raise RecapWeatherUnavailable(
            f"No Recap control cycle supplies issue {issue} through {required_last_day}"
        )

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
