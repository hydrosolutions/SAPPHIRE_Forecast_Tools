"""Explicitly publish and verify one Recap weather generation for a hydrological issue."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import math
import os
import re
import tempfile
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from uuid import uuid4

import extend_era5_reanalysis as era5
import pandas as pd
import Quantile_Mapping_OP as qm
import setup_library as sl
import snow_data_operational as snow
from recap_gateway import RecapGateway, RecapWeatherUnavailable
from recap_weather_state import (
    DEFAULT_WEATHER_API_URL,
    RecapWeatherState,
    WeatherGeneration,
    api_weather_backend,
    csv_weather_backend,
    uses_recap_weather,
)

logger = logging.getLogger(__name__)
PENDING_EXIT = 75
PENDING_SNOW_FAILED_EXIT = 76
_VARIABLES = ("P", "T")
_SAFE_FILENAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
_PAGE_SIZE = 1000


@dataclass(frozen=True)
class _PublicationRequest:
    first_day: date
    last_day: date
    streams: frozenset[str]
    backend_identity: str | None


class _UnsupportedPublicationRequest(ValueError):
    pass


def _required_setting(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(f"Missing {name}")
    return value


def _safe_name(name: str) -> str:
    if not isinstance(name, str) or not _SAFE_FILENAME.fullmatch(name):
        raise ValueError("Invalid weather file identifier")
    return name


def _inventories(control_hrus, ensemble_hrus):
    root = Path(_required_setting("ieasyforecast_configuration_path")).resolve()
    filename = Path(_required_setting("SAPPHIRE_RECAP_WEATHER_INVENTORY"))
    source = (root / filename).resolve()
    if filename.is_absolute() or not source.is_relative_to(root):
        raise ValueError("Weather inventory must be inside the configuration directory")
    inventory = json.loads(source.read_text(encoding="utf-8"))
    if not isinstance(inventory, dict):
        raise ValueError("Weather inventory must be an object")

    def geometries(stream, hrus):
        result = {}
        section = inventory.get(stream, {})
        if not isinstance(section, dict):
            raise ValueError("Weather inventory section must be an object")
        for hru in hrus:
            codes = section.get(hru)
            if (
                not isinstance(codes, list)
                or not codes
                or any(
                    not isinstance(code, str) or not code or code.strip() != code for code in codes
                )
                or len(set(codes)) != len(codes)
            ):
                raise ValueError("Every configured weather HRU needs distinct geometry strings")
            result[hru] = frozenset(codes)
        return result

    control = geometries("control", control_hrus)
    ensemble = geometries("ensemble", ensemble_hrus)
    # The current CM files have no shape dimension. Multiple shapes would
    # create duplicate dates for each member in the operational R consumer.
    if any(len(shapes) != 1 for shapes in ensemble.values()):
        raise ValueError("The operational ensemble file format requires one shape per HRU")
    return control, ensemble


def _ensemble_aliases(ensemble_hrus):
    filename = os.getenv("ieasyhydroforecast_config_file_data_gateway_name_twins")
    mapping = {}
    if filename and ensemble_hrus:
        config = Path(_required_setting("ieasyforecast_configuration_path")) / filename
        if config.exists():
            mapping = json.loads(config.read_text(encoding="utf-8"))["gateway_name_twins"]
    aliases = {hru: _safe_name(mapping.get(hru, hru)) for hru in ensemble_hrus}
    if len(set(aliases.values())) != len(aliases):
        raise ValueError("Recap ensemble HRUs map to the same output file")
    return aliases


def _validate_mapped_frame(frame, variable, first_day, last_day, identities, *, ensemble):
    keys = ["code", "ensemble_member"] if ensemble else ["code"]
    if frame.duplicated([*keys, "date"]).any():
        raise ValueError("Mapped Recap weather contains duplicate dates for an output identity")
    dates = pd.date_range(first_day, last_day)
    expected = pd.MultiIndex.from_tuples(
        [(*identity, day) for identity in identities for day in dates],
        names=[*keys, "date"],
    )
    values = frame.set_index([*keys, "date"])[variable]
    if values.reindex(expected).isna().any():
        raise ValueError("Mapped Recap weather does not cover the complete required window")


def _stage(selection, control_codes, ensemble_names, aliases, issue_date, required_last, lookahead):
    if set(selection.control) != set(control_codes) or set(selection.ensemble) != set(
        ensemble_names
    ):
        raise ValueError("Selected Recap weather HRUs do not match the configured inventory")

    parameter_path = Path(_required_setting("ieasyhydroforecast_models_and_scalers_path")) / (
        _required_setting("ieasyhydroforecast_Q_MAP_PARAM_PATH")
    )
    first_day = issue_date - timedelta(days=1)
    control_last = min(selection.last_day, lookahead)
    last_day = control_last
    for hru, names in ensemble_names.items():
        frame = selection.ensemble[hru]
        if set(frame["name"]) != names or set(frame["ensemble_member"]) != set(range(1, 51)):
            raise ValueError("Selected Recap ensemble shapes or members do not match inventory")
        last_day = min(last_day, frame.groupby("ensemble_member")["date"].max().min().date())
    if last_day < required_last:
        raise ValueError("Selected Recap weather falls short of the required coverage")
    cutoff = pd.Timestamp(lookahead)
    control, ensemble = {}, {}
    for hru, codes in control_codes.items():
        frame = selection.control[hru]
        if set(frame["code"]) != codes:
            raise ValueError("Selected Recap control geometries do not match inventory")
        mapped = qm.map_staged_recap_weather(
            frame.loc[frame["date"] <= cutoff], parameter_path, hru
        )
        for variable, values in zip(_VARIABLES, mapped, strict=True):
            _validate_mapped_frame(
                values,
                variable,
                first_day,
                control_last,
                [(code,) for code in codes],
                ensemble=False,
            )
        control[hru] = mapped

    for hru in ensemble_names:
        frame = selection.ensemble[hru]
        alias = aliases[hru]
        frame = frame.loc[frame["date"] <= pd.Timestamp(last_day)].assign(code=alias)
        # Match the existing ensemble mapping, which uses the last control HRU's parameters.
        mapped = qm.map_staged_recap_weather(
            frame, parameter_path, next(reversed(control)), ensemble=True
        )
        for variable, values in zip(_VARIABLES, mapped, strict=True):
            _validate_mapped_frame(
                values,
                variable,
                issue_date + timedelta(days=1),
                last_day,
                [(alias, member) for member in range(1, 51)],
                ensemble=True,
            )
        ensemble[alias] = mapped

    return control, ensemble, first_day, last_day


def _intended_api_values(control, first_day):
    values = {variable: {} for variable in _VARIABLES}
    for mapped in control.values():
        for variable, frame in zip(_VARIABLES, mapped, strict=True):
            recent = frame.loc[frame["date"] >= pd.Timestamp(first_day)]
            for row in recent[["code", "date", variable]].itertuples(index=False, name=None):
                code, timestamp, value = row
                key = (code, timestamp.date())
                rounded = None if pd.isna(value) else round(float(value), 3)
                if values[variable].setdefault(key, rounded) != rounded:
                    raise ValueError(
                        "Control HRUs have conflicting values for the same meteo API key"
                    )
    return values


def _api_records(variable, values):
    return [
        {
            "meteo_type": variable,
            "code": code,
            "date": day.isoformat(),
            "value": value,
            "norm": norm,
            "day_of_year": day.timetuple().tm_yday,
        }
        for (code, day), (value, norm) in sorted(values.items())
    ]


def _write_api_batch(client, records):
    for offset in range(0, len(records), _PAGE_SIZE):
        batch = records[offset : offset + _PAGE_SIZE]
        if client.write_meteo(batch) != len(batch):
            raise RuntimeError("Meteo API write did not acknowledge all records")


def _read_api(client, variable, codes, first_day):
    values = {}
    skip = 0
    while True:
        page = client.read_meteo(
            meteo_type=variable, start_date=first_day.isoformat(), skip=skip, limit=_PAGE_SIZE
        )
        if not page.empty:
            for row in page.itertuples(index=False):
                code = str(row.code)
                if code not in codes:
                    continue
                day = pd.Timestamp(row.date).date()
                key = (code, day)
                if key in values or day < first_day:
                    raise ValueError("Meteo API returned duplicate or out-of-range data")
                value = None if pd.isna(row.value) else float(row.value)
                norm = None if pd.isna(row.norm) else float(row.norm)
                if value is not None and not math.isfinite(value):
                    raise ValueError("Meteo API returned a non-finite value")
                values[key] = value, norm
        if len(page) < _PAGE_SIZE:
            return values
        skip += len(page)


def _verify_final_api(client, intended, issue_date, first_day, lookahead):
    for variable, expected in intended.items():
        codes = {code for code, _ in expected}
        actual = _read_api(client, variable, codes, first_day)
        stale = {}
        for key, (value, norm) in actual.items():
            if value is not None and expected.get(key) is None:
                if not issue_date <= key[1] <= lookahead:
                    raise ValueError(
                        "Unexpected finite meteo API value outside the clearable window"
                    )
                stale[key] = (None, norm)

        if stale:
            _write_api_batch(client, _api_records(variable, stale))
            actual = _read_api(client, variable, codes, first_day)

        for key, expected_value in expected.items():
            recorded = actual.get(key, (None, None))[0]
            if expected_value is None and recorded is None:
                continue
            if (
                expected_value is None
                or recorded is None
                or not math.isclose(expected_value, recorded, rel_tol=0, abs_tol=1e-9)
            ):
                raise ValueError("Meteo API read-back differs from the mapped Recap values")

        if any(
            value is not None and expected.get(key) is None for key, (value, _) in actual.items()
        ):
            raise ValueError("Unexpected finite meteo data survived publication")


def _write_csv(path, frame):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False
        ) as stream:
            temporary = Path(stream.name)
            frame.to_csv(stream, index=False)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temporary, path.stat().st_mode & 0o777 if path.exists() else 0o644)
        os.replace(temporary, path)
        temporary = None
        for directory in (path.parent, path.parent.parent):
            directory_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _csv_outputs(intermediate, control, ensemble):
    outputs = {}
    for mapped, variable_path, suffix in (
        (control, "ieasyhydroforecast_OUTPUT_PATH_CM", "control_member"),
        (ensemble, "ieasyhydroforecast_OUTPUT_PATH_ENS", "ensemble_forecast"),
    ):
        if not mapped:
            continue
        directory = intermediate / _required_setting(variable_path)
        for hru, frames in mapped.items():
            for variable, frame in zip(_VARIABLES, frames, strict=True):
                columns = ["date", variable, "code"]
                if suffix == "ensemble_forecast":
                    columns.append("ensemble_member")
                path = directory / f"{hru}_{variable}_{suffix}.csv"
                outputs[path] = frame[columns].reset_index(drop=True)
    return outputs


def _verify_csv_outputs(outputs):
    for path, expected in outputs.items():
        actual = pd.read_csv(path, dtype={"code": str}, parse_dates=["date"])
        pd.testing.assert_frame_equal(actual, expected, check_dtype=False, rtol=1e-12, atol=1e-12)


def _publication_scope(control, ensemble, aliases, lead_days):
    """Distinguish receipts across input inventories and configured sink paths."""
    config = (
        [(hru, sorted(codes)) for hru, codes in control.items()],
        [(hru, aliases[hru], sorted(names)) for hru, names in ensemble.items()],
        lead_days,
        os.getenv("ieasyhydroforecast_OUTPUT_PATH_CM"),
        os.getenv("ieasyhydroforecast_OUTPUT_PATH_ENS") if ensemble else None,
        os.getenv("ieasyhydroforecast_OUTPUT_PATH_REANALYSIS"),
        os.getenv("ieasyhydroforecast_models_and_scalers_path"),
        os.getenv("ieasyhydroforecast_Q_MAP_PARAM_PATH"),
    )
    return hashlib.sha256(json.dumps(config).encode()).hexdigest()[:24]


def _publish_weather(state, writer, intermediate, issue_date):
    _publish_requested_weather(state, writer, intermediate, issue_date, None)


def _publish_requested_weather(state, writer, intermediate, issue_date, request):
    control_hrus = tuple(
        _safe_name(hru.strip())
        for hru in _required_setting("ieasyhydroforecast_HRU_CONTROL_MEMBER").split(",")
    )
    if len(set(control_hrus)) != len(control_hrus):
        raise ValueError("Control weather HRUs must be distinct")
    ensemble_required = any(
        qm._env_flag_is_true(os.getenv(key))
        for key in (
            "ieasyhydroforecast_run_CM_models",
            "ieasyhydroforecast_ensemble_forcing_required",
        )
    )
    ensemble_hrus = (
        qm._parse_ensemble_hru_list(_required_setting("ieasyhydroforecast_HRU_ENSEMBLE"))
        if ensemble_required
        else []
    )
    if ensemble_required and not ensemble_hrus:
        raise ValueError("Ensemble weather needs configured HRUs")
    ensemble_hrus = tuple(_safe_name(hru) for hru in ensemble_hrus)
    streams = frozenset({"weather", "ensemble"} if ensemble_required else {"weather"})
    final_day_fallback = (
        not ensemble_required
        and os.getenv("SAPPHIRE_ML_IMPUTE_LAST_WEATHER_DAY", "true").lower() == "true"
    )
    minimum_last_day = issue_date + timedelta(days=10 if final_day_fallback else 11)
    first_day = issue_date - timedelta(days=1)
    lead_days = int(os.getenv("ieasyhydroforecast_ECMWF_IFS_lead_time", "15"))
    if lead_days < 11:
        raise ValueError("Configured Recap lookahead must allow the full 11-day forecast")
    lookahead = issue_date + timedelta(days=lead_days)
    if request is not None:
        if not first_day <= request.first_day <= issue_date <= request.last_day <= lookahead:
            raise _UnsupportedPublicationRequest(
                "Requested Recap weather window does not match the supported operational window"
            )
        if not request.streams <= streams:
            raise _UnsupportedPublicationRequest(
                "Requested Recap weather streams are unavailable in the configuration"
            )
        minimum_last_day = max(minimum_last_day, request.last_day)
    control_codes, ensemble_names = _inventories(control_hrus, ensemble_hrus)
    aliases = _ensemble_aliases(ensemble_hrus)
    api_enabled = os.getenv("SAPPHIRE_API_ENABLED", "true").lower() == "true"
    api_url = os.getenv("SAPPHIRE_API_URL", DEFAULT_WEATHER_API_URL)
    backend = (
        api_weather_backend(api_url)
        if api_enabled
        else csv_weather_backend(
            intermediate, intermediate / _required_setting("ieasyhydroforecast_OUTPUT_PATH_CM")
        )
    )
    if (
        request is not None
        and request.backend_identity is not None
        and request.backend_identity != backend
    ):
        raise _UnsupportedPublicationRequest(
            "Requested Recap weather backend does not match the configured backend"
        )
    scope = _publication_scope(control_codes, ensemble_names, aliases, lead_days)
    prefix = f"{backend}.{scope}-"
    current = state.ready()
    if (
        current
        and current.generation.startswith(prefix)
        and current.covers(issue_date, first_day, minimum_last_day, streams)
    ):
        logger.info(
            "Reusing verified Recap weather for issue %s from %s", issue_date, current.cycle
        )
        return

    selection = RecapGateway(
        _required_setting("ieasyhydroforecast_API_KEY_GATEAWAY")
    ).select_weather(
        control_hrus,
        ensemble_hrus,
        issue_date - timedelta(days=365),
        issue_date,
        required_last_day=minimum_last_day,
        expected_control_codes=control_codes,
        expected_ensemble_names=ensemble_names,
    )
    control, ensemble, first_day, last_day = _stage(
        selection, control_codes, ensemble_names, aliases, issue_date, minimum_last_day, lookahead
    )
    csv_outputs = _csv_outputs(intermediate, control, ensemble)
    intended = _intended_api_values(control, first_day)
    client = None
    if api_enabled:
        if not era5.SAPPHIRE_API_AVAILABLE:
            raise RuntimeError("Meteo API client is unavailable")
        client = era5.SapphirePreprocessingClient(base_url=api_url)
        if not client.readiness_check():
            raise RuntimeError("Meteo API is unavailable")

    generation = WeatherGeneration(
        issue_date, selection.cycle, first_day, last_day, streams, f"{prefix}{uuid4().hex}"
    )
    writer.begin(generation)
    for path, frame in csv_outputs.items():
        _write_csv(path, frame)
    if client is not None:
        for variable, values in intended.items():
            finite = {key: (value, None) for key, value in values.items() if value is not None}
            _write_api_batch(client, _api_records(variable, finite))
    era5.main(forecast_date=issue_date, api_client=client, forecast_values=intended)
    _verify_csv_outputs(csv_outputs)
    if client is not None:
        _verify_final_api(client, intended, issue_date, first_day, lookahead)
    writer.publish(generation)
    logger.info(
        "Verified Recap weather for issue %s from %s through %s",
        issue_date,
        selection.cycle,
        last_day,
    )


def _run_with_snow(state, intermediate, issue_date):
    return _run_requested_weather_with_snow(state, intermediate, issue_date, None)


def _run_requested_weather_with_snow(state, intermediate, issue_date, request):
    status = 0
    with state.writer() as writer:
        try:
            if request is None:
                _publish_weather(state, writer, intermediate, issue_date)
            else:
                _publish_requested_weather(state, writer, intermediate, issue_date, request)
        except _UnsupportedPublicationRequest as exc:
            logger.error("%s", exc)
            return 1
        except RecapWeatherUnavailable:
            logger.info("Recap weather pending for issue %s", issue_date)
            status = PENDING_EXIT
        except Exception as exc:
            logger.error(
                "Recap weather publication failed for issue %s (%s)", issue_date, type(exc).__name__
            )
            status = 1
        snow_error = ""
        try:
            snow_status = snow.main(forecast_date=issue_date)
        except SystemExit as exc:
            snow_status = exc.code
        except Exception as exc:
            snow_error = f" ({type(exc).__name__})"
            snow_status = 1
        if snow_status not in (None, 0):
            logger.error("Snow processing failed for issue %s%s", issue_date, snow_error)
            status = PENDING_SNOW_FAILED_EXIT if status == PENDING_EXIT else 1
    return status


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--issue-date", type=date.fromisoformat, required=True)
    parser.add_argument("--first-day", type=date.fromisoformat)
    parser.add_argument("--last-day", type=date.fromisoformat)
    parser.add_argument("--streams")
    parser.add_argument("--backend-identity")
    args = parser.parse_args(argv)
    request = None
    if any(
        value is not None
        for value in (args.first_day, args.last_day, args.streams, args.backend_identity)
    ):
        if args.first_day is None or args.last_day is None or args.streams is None:
            parser.error("explicit publication requires --first-day, --last-day and --streams")
        requested_streams = args.streams.split(",")
        streams = frozenset(requested_streams)
        if len(streams) != len(requested_streams) or not {"weather"} <= streams <= {
            "weather",
            "ensemble",
        }:
            parser.error("explicit publication requires weather and optional ensemble forcing")
        request = _PublicationRequest(args.first_day, args.last_day, streams, args.backend_identity)
    try:
        sl.load_environment()
        if (
            not uses_recap_weather(
                os.getenv("SAPPHIRE_DG_PROVIDER"), os.getenv("ieasyhydroforecast_organization")
            )
            or os.getenv("SAPPHIRE_SYNC_MODE", "operational").strip().lower() != "operational"
        ):
            logger.error("Explicit publication requires the Recap provider in operational mode")
            return 1
        intermediate = Path(_required_setting("ieasyforecast_intermediate_data_path"))
        state = RecapWeatherState(intermediate)
        if request is None:
            return _run_with_snow(state, intermediate, args.issue_date)
        return _run_requested_weather_with_snow(state, intermediate, args.issue_date, request)
    except Exception as exc:
        logger.error("Could not run explicit Recap publication (%s)", type(exc).__name__)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
