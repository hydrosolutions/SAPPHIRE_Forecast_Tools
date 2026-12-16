"""Translate Recap exports to the preprocessing module's daily forcing frames."""

import logging
import os
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from time import sleep
from types import MappingProxyType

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
_IFS_EARLY_DAY_GRID = tuple(range(0, 24 * 60, 3 * 60))
_IFS_LATE_DAY_GRID = tuple(range(0, 24 * 60, 6 * 60))
_DAY_GRIDS = {tuple(range(0, 24 * 60, 60)), _IFS_EARLY_DAY_GRID, _IFS_LATE_DAY_GRID}
_IFS_NOON_TRANSITION_GRID = tuple(hour * 60 for hour in (0, 3, 6, 9, 12, 18))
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
    """A well-formed weather export did not cover the required window."""


class RecapWeatherUnavailable(RecapForcingError):
    """No allowed weather cycle is published with sufficient coverage."""

    def __init__(
        self, message: str, *, expected_codes: Mapping[str, Collection[str]] | None = None
    ):
        super().__init__(message)
        self.expected_codes = {
            hru: frozenset(codes) for hru, codes in (expected_codes or {}).items()
        }


@dataclass(frozen=True)
class RecapWeatherSelection:
    """A staged weather cycle and its daily frames, indexed by configured HRU."""

    cycle: datetime
    control: Mapping[str, pd.DataFrame]
    ensemble: Mapping[str, pd.DataFrame]
    last_day: date

    def __post_init__(self):
        object.__setattr__(self, "control", MappingProxyType(dict(self.control)))
        object.__setattr__(self, "ensemble", MappingProxyType(dict(self.ensemble)))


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


def _numeric_values(raw: pd.DataFrame, *, strict: bool = False) -> pd.DataFrame:
    if not isinstance(raw.index, pd.DatetimeIndex):
        raise RecapForcingError("Recap export has no datetime index")
    values = drop_provenance(raw).copy()
    values.index = pd.to_datetime(values.index, utc=True).tz_convert(None)
    values.columns = values.columns.astype(str)
    if (
        not len(values.columns)
        or (values.empty and not strict)
        or values.index.hasnans
        or not values.index.is_unique
    ):
        raise RecapForcingError("Recap export has empty or invalid timestamps")
    if not values.columns.is_unique:
        raise RecapForcingError("Recap export contains duplicate geometry names")

    values = values.sort_index()
    numeric = values.apply(pd.to_numeric, errors="coerce")
    if strict and (numeric.isna() & values.notna()).any(axis=None):
        raise RecapForcingError("Recap weather export contains nonnumeric geometry values")
    return numeric


def _standalone_ifs_day_grid(day: date, cycle: datetime) -> tuple[int, ...]:
    transition_day = cycle.date() + timedelta(days=6)
    if day < transition_day:
        return _IFS_EARLY_DAY_GRID
    if day == transition_day and cycle.hour == 12:
        return _IFS_NOON_TRANSITION_GRID
    return _IFS_LATE_DAY_GRID


def _aggregate_days(
    values: pd.DataFrame,
    *,
    accumulate: bool,
    forecast_cycle: datetime | None = None,
    require_ifs_cadence: bool = False,
) -> pd.DataFrame:
    """Aggregate only complete UTC days and retain missing values per shape."""
    day = values.index.normalize()
    minute = (values.index - day) // pd.Timedelta(minutes=1)
    grids = pd.Series(minute, index=day).groupby(level=0).agg(tuple)
    if require_ifs_cadence:
        if forecast_cycle is None:
            raise ValueError("Standalone IFS cadence validation requires a forecast cycle")
        full_days = pd.Series(
            [
                grid == _standalone_ifs_day_grid(d.date(), forecast_cycle)
                for d, grid in grids.items()
            ],
            index=grids.index,
            dtype=bool,
        )
        off_grid = values.index != values.index.floor("h")
        full_days.loc[day[off_grid].unique()] = False
    else:
        full_days = grids.isin(_DAY_GRIDS)
    mixed_day = None
    if forecast_cycle is not None and forecast_cycle.hour == 12:
        # At lead 144h, the noon IFS run shifts from 3h to 6h intervals.
        transition_day = pd.Timestamp(forecast_cycle.date() + timedelta(days=6))
        if tuple(minute[day == transition_day]) == _IFS_NOON_TRANSITION_GRID and (
            not require_ifs_cadence or full_days.loc[transition_day]
        ):
            full_days.loc[transition_day] = True
            mixed_day = transition_day

    values = values.loc[day.isin(full_days.index[full_days])].replace([np.inf, -np.inf], np.nan)

    grouped = values.groupby(values.index.normalize())
    daily = grouped.sum(min_count=1) if accumulate else grouped.mean()
    if mixed_day is not None and not accumulate:
        # Give each temperature value the weight of its interval.
        durations = np.diff((*_IFS_NOON_TRANSITION_GRID, 24 * 60))
        samples = grouped.get_group(mixed_day)
        daily.loc[mixed_day] = samples.mul(durations, axis=0).sum() / durations.sum()
    daily = daily.where(grouped.count().eq(grouped.size(), axis=0)).dropna(how="all")
    daily.index.name = "date"
    return daily


def _complete_days(raw: pd.DataFrame, *, accumulate: bool) -> pd.DataFrame:
    daily = _aggregate_days(_numeric_values(raw), accumulate=accumulate)
    if daily.empty:
        raise RecapForcingError("Recap export contains no complete UTC days")
    return daily


def _paired_weather(p: pd.DataFrame, t: pd.DataFrame) -> pd.DataFrame:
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


def _weather_frame(p_raw: pd.DataFrame, t_raw: pd.DataFrame) -> pd.DataFrame:
    p = _complete_days(p_raw, accumulate=True) * 1000
    t = _complete_days(t_raw, accumulate=False) - 273.15
    if set(p.columns) != set(t.columns):
        raise RecapForcingError("Recap precipitation and temperature cover different geometries")
    paired = _paired_weather(p, t)
    if set(paired.code) != set(p.columns):
        raise RecapForcingError("A Recap weather geometry has no paired daily values")
    return paired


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
    p_values, t_values, cycle, issue, required_last_day, *, truncate_tail: bool
) -> pd.DataFrame:
    p = (_aggregate_days(p_values, accumulate=True, forecast_cycle=cycle) * 1000).replace(
        [np.inf, -np.inf], np.nan
    )
    t = (_aggregate_days(t_values, accumulate=False, forecast_cycle=cycle) - 273.15).replace(
        [np.inf, -np.inf], np.nan
    )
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
    return _paired_weather(p, t)


def _verify_weather_provenance(raw: pd.DataFrame, cycle: datetime) -> None:
    if not raw.columns.is_unique or not {"source", "source_run"}.issubset(raw.columns):
        raise RecapForcingError("Recap weather export has missing or ambiguous provenance columns")
    tail = raw.loc[pd.to_datetime(raw.index, utc=True) >= cycle, ["source", "source_run"]]
    if not tail["source"].eq("ifs").fillna(False).all():
        raise RecapForcingError("Recap weather forecast source does not match IFS")
    for value in tail["source_run"].unique():
        try:
            run = pd.Timestamp(value)
        except (ValueError, TypeError, OverflowError):
            raise RecapForcingError("Recap weather forecast has invalid cycle provenance") from None
        if pd.isna(run) or run.utcoffset() != timedelta(0) or run != cycle:
            raise RecapForcingError(
                "Recap weather forecast provenance does not match the requested cycle"
            )


def _select_weather_frame(
    exports: Iterator[pd.DataFrame],
    cycle: datetime,
    start: date,
    end: date,
    label: str,
    expected: Collection[str],
    *,
    allow_final_day_fallback: bool,
    require_ifs_cadence: bool = False,
) -> tuple[pd.DataFrame, date]:
    raw_values = []
    for raw in exports:
        if not isinstance(raw, pd.DataFrame) or not isinstance(raw.index, pd.DatetimeIndex):
            raise RecapForcingError("Recap weather export has no datetime index")
        _verify_weather_provenance(raw, cycle)
        raw_values.append(_numeric_values(raw, strict=True))
    p_values, t_values = raw_values
    p_codes, t_codes = set(p_values.columns), set(t_values.columns)
    if not set(expected).issubset(p_codes & t_codes):
        raise _InsufficientWeatherCoverage(f"Recap {label} is missing expected geometries")
    if p_codes != t_codes:
        raise RecapForcingError("Recap precipitation and temperature cover different geometries")

    p = (
        _aggregate_days(
            p_values, accumulate=True, forecast_cycle=cycle, require_ifs_cadence=require_ifs_cadence
        )
        * 1000
    ).replace([np.inf, -np.inf], np.nan)
    t = (
        _aggregate_days(
            t_values,
            accumulate=False,
            forecast_cycle=cycle,
            require_ifs_cadence=require_ifs_cadence,
        )
        - 273.15
    ).replace([np.inf, -np.inf], np.nan)
    dates = p.index.union(t.index)
    paired = p.reindex(dates).notna() & t.reindex(dates).notna()
    window = paired.reindex(pd.date_range(start, end), fill_value=False)
    if not window.all(axis=None):
        raise _InsufficientWeatherCoverage(
            f"Recap {label} lacks complete daily forcing from {start} through {end}"
        )

    frame = _paired_weather(p, t)
    if allow_final_day_fallback:
        final_day = pd.Timestamp(end) + pd.Timedelta(days=1)
        incomplete = ~paired.reindex([final_day], fill_value=False).iloc[0]
        for values in (p_values, t_values):
            later = values.loc[values.index >= final_day + pd.Timedelta(days=1), incomplete]
            if later.replace([np.inf, -np.inf], np.nan).notna().any(axis=None):
                raise _InsufficientWeatherCoverage(
                    f"Recap {label} has an interior weather gap on {final_day.date()}"
                )

        # Keep a complete daily value even if its counterpart needs imputation.
        partial = (
            pd.DataFrame({"P": p.reindex([final_day]).iloc[0], "T": t.reindex([final_day]).iloc[0]})
            .loc[incomplete]
            .dropna(how="all")
        )
        if not partial.empty:
            partial = partial.rename_axis("code").reset_index().assign(date=final_day)
            frame = pd.concat([frame, partial[frame.columns]], ignore_index=True)

    complete = paired.reindex(pd.date_range(start, paired.index.max()), fill_value=False).all(
        axis=1
    )
    last_day = complete.index[complete.cummin()][-1].date()
    return frame, last_day


def _require_window(frame, grouping, start: date, end: date, label: str) -> None:
    dates = pd.date_range(start, end)
    recent = frame.loc[frame.date.isin(dates)]
    expected_groups = frame[grouping].drop_duplicates()
    covered = recent.groupby(grouping, sort=False).date.nunique()
    if len(covered) != len(expected_groups) or not covered.eq(len(dates)).all() or frame.empty:
        raise RecapForcingError(
            f"Recap {label} lacks complete daily forcing from {start} through {end}"
        )


def operational_control_cycles(issue: date) -> tuple[datetime, ...]:
    yesterday = issue - timedelta(days=1)
    return (
        datetime.combine(issue, time(0), tzinfo=UTC),
        datetime.combine(yesterday, time(12), tzinfo=UTC),
        datetime.combine(yesterday, time(0), tzinfo=UTC),
    )


class RecapGateway:
    """Fetch the daily inputs used by the existing calibration and API writers."""

    def __init__(self, api_key: str, *, timeout_s: int = 90):
        host = os.getenv("SAPPHIRE_RECAP_DG_URL", _RECAP_URL).strip()
        if not host.startswith("https://"):
            raise ValueError("SAPPHIRE_RECAP_DG_URL must use HTTPS")
        self.client = RecapClient(
            ApiClientConfig(base_url=host, api_key=api_key, timeout_s=timeout_s)
        )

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
        for cycle in operational_control_cycles(issue):
            run_date, run_hour = cycle.date(), cycle.hour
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
                        p_values, t_values, cycle, issue, required_last_day, truncate_tail=fallback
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
            f"No Recap control cycle supplies issue {issue} through {required_last_day}",
            expected_codes=expected_codes,
        )

    def standalone_control_weather(
        self,
        hru: str,
        cycle: datetime,
        start: date,
        end: date,
        expected: Collection[str],
        *,
        allow_final_day_fallback: bool,
    ) -> pd.DataFrame:
        exports = (
            self.client.ecmwf.ifs_forecast(
                hru_code=hru,
                variable=variable,
                run_date=cycle.date(),
                run_hour=cycle.hour,
                ifs_type="fc",
                level_type="sfc",
                grid_resolution="0p1",
            )
            for _, variable in _WEATHER.values()
        )
        frame, last_day = _select_weather_frame(
            exports,
            cycle,
            start,
            end,
            "standalone control weather",
            expected,
            allow_final_day_fallback=allow_final_day_fallback,
            require_ifs_cadence=True,
        )
        return frame.loc[frame.date.between(pd.Timestamp(start), pd.Timestamp(last_day))]

    def _control_exports(self, hru: str, start: date, run_date: date, run_hour: int):
        for era5, variable in _WEATHER.values():
            yield _download(
                self.client.ecmwf.operational,
                f"operational weather {variable}",
                hru_code=hru,
                start_date=start,
                era5_variable_name=era5,
                ifs_variable_name=variable,
                forecast_run_date=run_date,
                forecast_run_hour=run_hour,
            )

    def _ensemble_exports(self, hru: str, member: int, run_date: date, run_hour: int):
        for _, variable in _WEATHER.values():
            yield _download(
                self.client.ecmwf.ifs_forecast,
                f"ensemble weather {variable}, member {member}",
                hru_code=hru,
                variable=variable,
                run_date=run_date,
                run_hour=run_hour,
                ifs_type="pf",
                member=member,
            )

    def select_weather(
        self,
        control_hrus: Sequence[str],
        ensemble_hrus: Sequence[str] | None,
        start: date,
        issue: date,
        *,
        required_last_day: date,
        expected_control_codes: Mapping[str, Collection[str]] | None = None,
        expected_ensemble_names: Mapping[str, Collection[str]] | None = None,
    ) -> RecapWeatherSelection:
        """Stage one complete Recap candidate without publishing any outputs.

        The caller may request issue + 10 as its minimum when the consumer has
        enabled final-day imputation. This method checks its coverage condition
        without adding any values to the staged forcing.
        """
        control_hrus = tuple(control_hrus)
        ensemble_hrus = tuple(ensemble_hrus or ())
        if not control_hrus or len(set(control_hrus)) != len(control_hrus):
            raise ValueError("Recap weather needs a nonempty list of distinct control HRUs")
        if len(set(ensemble_hrus)) != len(ensemble_hrus):
            raise ValueError("Recap weather needs distinct ensemble HRUs")
        recent_start = issue - timedelta(days=1)
        first_target = issue + timedelta(days=1)
        if start > recent_start or required_last_day < (first_target if ensemble_hrus else issue):
            raise ValueError("Invalid Recap weather coverage window")

        fallback_day = issue + timedelta(days=_MIN_WEATHER_LEAD_DAYS)
        rejected = []
        for run_date, run_hour in ((issue, 0), (recent_start, 12), (recent_start, 0)):
            cycle = datetime.combine(run_date, time(run_hour), tzinfo=UTC)
            logger.info("Checking Recap weather cycle %s for issue %s", cycle.isoformat(), issue)
            control, ensemble, control_ends = {}, {}, []
            try:
                for hru in control_hrus:
                    frame, end = _select_weather_frame(
                        self._control_exports(hru, start, run_date, run_hour),
                        cycle,
                        recent_start,
                        required_last_day,
                        f"control HRU {hru}",
                        (expected_control_codes or {}).get(hru, ()),
                        allow_final_day_fallback=required_last_day == fallback_day,
                    )
                    control[hru] = frame
                    control_ends.append(end)
                last_day = min(control_ends)
                ensemble_end = last_day
                for hru in ensemble_hrus:
                    members = []
                    for member in range(1, 51):
                        frame, end = _select_weather_frame(
                            self._ensemble_exports(hru, member, run_date, run_hour),
                            cycle,
                            first_target,
                            required_last_day,
                            f"ensemble HRU {hru}, member {member}",
                            (expected_ensemble_names or {}).get(hru, ()),
                            allow_final_day_fallback=required_last_day == fallback_day,
                        )
                        ensemble_end = min(ensemble_end, end)
                        members.append(
                            frame.assign(name=frame["code"], code=hru, ensemble_member=member)
                        )
                    ensemble[hru] = pd.concat(members, ignore_index=True)
                # Control may extend beyond the requested ensemble window. Keep
                # any extra dates only through the verified common member tail.
                ensemble = {
                    hru: frame.loc[frame.date.le(pd.Timestamp(ensemble_end))].reset_index(drop=True)
                    for hru, frame in ensemble.items()
                }
            except (_MissingExport, _InsufficientWeatherCoverage) as error:
                reason = f"{cycle.isoformat()} ({error})"
                rejected.append(reason)
                logger.info("Rejected Recap weather cycle %s", reason)
                continue
            except RecapForcingError:
                raise
            except Exception as error:
                # Unexpected SDK/parquet failures may carry request metadata.
                raise RecapForcingError(
                    f"Recap weather cycle {cycle.isoformat()} failed ({type(error).__name__})"
                ) from None

            logger.info("Selected Recap weather cycle %s through %s", cycle.isoformat(), last_day)
            return RecapWeatherSelection(cycle, control, ensemble, last_day)

        raise RecapWeatherUnavailable(
            f"No usable Recap weather cycle for issue {issue}: " + ", ".join(rejected)
        )

    def operational_weather(self, hru: str, start: date, issue: date) -> pd.DataFrame:
        p, t = self._control_exports(hru, start, issue, 0)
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
            p, t = self._ensemble_exports(hru, member, issue, 0)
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
