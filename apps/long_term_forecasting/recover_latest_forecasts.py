"""Retry latest configured LT issues or one explicitly authorized exact member batch.

The API is restart state. A fresh handoff authorizes exact derived rebuilds;
no historical maintenance, model training or skill recalculation is invoked.
"""

import argparse
import calendar
import datetime as dt
import json
import os
import sys
import tempfile
from contextlib import contextmanager, redirect_stdout
from dataclasses import replace
from pathlib import Path

# Keep the application __init__.py ahead of the shared library.
sys.path.append(str(Path(__file__).resolve().parents[1] / "iEasyHydroForecast"))

import pandas as pd
from long_term_recovery_io import (
    destination_hash,
    eligible,
    healthy,
    identity,
    key_tuple,
    preserve_metadata,
    read_exact,
    write_verified,
)
from recap_weather_state import (
    WeatherNotReady,
    WeatherReadRequest,
    api_weather_backend,
    requested_weather_issue,
)


def latest_issue(reference, issue_day, months):
    reference = dt.date.fromisoformat(str(reference))
    if isinstance(issue_day, bool) or not 1 <= int(issue_day) <= 31:
        raise ValueError("Invalid configured issue day")
    if not months or any(isinstance(m, bool) or int(m) != m or not 1 <= m <= 12 for m in months):
        raise ValueError("Invalid configured forecast months")
    for back in range(13):
        year, month0 = divmod(reference.year * 12 + reference.month - 1 - back, 12)
        month = month0 + 1
        if month in months:
            candidate = dt.date(
                year, month, min(int(issue_day), calendar.monthrange(year, month)[1])
            )
            if candidate <= reference:
                return candidate
    raise ValueError("No due issue in configured calendar")


def expected_key(config, model, issue, code):
    from lt_utils import map_model_name_to_model_type
    from post_process_lt_forecast import adjust_forecast_dates_dynamic, adjust_forecast_dates_only

    # Date-only helpers use a sentinel, never actual model output, as authority.
    sentinel = pd.DataFrame(
        [
            dict(
                date=pd.Timestamp(issue),
                code=code,
                flag=1,
                valid_from=pd.Timestamp(issue),
                valid_to=pd.Timestamp(issue),
            )
        ]
    )
    lead = config.get_operational_month_lead_time()
    if config.get_calendar_month_adjustment():
        start = pd.Timestamp(issue).replace(day=1) + pd.DateOffset(months=lead)
        end = start + pd.offsets.MonthEnd(0)
    elif config.get_target_start_month() is not None:
        adjusted = adjust_forecast_dates_only(
            sentinel, config.get_target_start_month(), config.get_target_end_month()
        )
        start, end = adjusted.iloc[0][["valid_from", "valid_to"]]
    else:
        adjusted = adjust_forecast_dates_dynamic(
            sentinel, lead, config.get_forecast_horizon_months()
        )
        start, end = adjusted.iloc[0][["valid_from", "valid_to"]]
    return identity(
        dict(
            horizon_type=config.get_horizon_type(),
            horizon_value=lead,
            code=code,
            model_type=map_model_name_to_model_type(model),
            date=issue,
            valid_from=start,
            valid_to=end,
        )
    )


def _forecast_station_code(input_code):
    """Match the station code serialized by prepare_long_forecast_records."""
    try:
        return str(int(input_code))
    except ValueError:
        raise ValueError("Exact recovery station aliases must be integer codes") from None


def _exact_base_data_codes(temporal, config, model, issue, codes):
    """Find canonical stations with finite inputs at the required offsets."""
    requirements = config.get_data_dependencies(model_name=model)
    dates = pd.to_datetime(temporal["date"])
    temporal_codes = temporal["code"].astype(str)
    required_columns = {"EMCWF_Forecast": ["P", "T"], "Discharge": ["discharge"]}
    available = set(codes)
    for dependency, columns in required_columns.items():
        if dependency not in requirements:
            continue
        if not set(columns).issubset(temporal.columns):
            return []
        finite = (
            temporal[columns]
            .apply(pd.to_numeric, errors="coerce")
            .abs()
            .lt(float("inf"))
            .fillna(False)
            .all(axis=1)
        )
        recent = dates.ge(pd.Timestamp(issue) - pd.Timedelta(days=requirements[dependency]))
        if dependency == "Discharge":
            recent &= dates.le(pd.Timestamp(issue))
        available &= set(temporal_codes[finite & recent])
    return [code for code in codes if code in available]


def _require_weather_request(weather_request, issue, reference_date=None):
    as_of = issue if reference_date is None else reference_date
    if not isinstance(weather_request, WeatherReadRequest) or weather_request.issue_date != as_of:
        required_date = (
            "the same issue" if reference_date is None else "the captured operating date"
        )
        raise ValueError(f"Exact long-term recovery requires a weather request for {required_date}")
    return as_of


def _compute(
    config,
    model,
    issue,
    codes,
    writer,
    cache,
    *,
    exact=False,
    weather_request=None,
    reference_date=None,
):
    from __init__ import get_today, initialize_today
    from data_interface import DataInterfaceDB
    from run_forecast import run_single_model

    previous_date = get_today() if exact else None
    load_options = {}
    as_of = issue
    if exact:
        as_of = _require_weather_request(weather_request, issue, reference_date)
        load_options["recap_weather"] = replace(weather_request, station_codes=tuple(codes))
        canonical_codes = [_forecast_station_code(code) for code in codes]
        if canonical_codes != codes:
            load_options["normalize_station_aliases"] = True
    initialize_today(as_of.isoformat())
    try:
        cache_key = (as_of, tuple(codes), config.get_forcing_HRU())
        if cache_key not in cache:
            interface = DataInterfaceDB(station_codes=codes)
            cache[cache_key] = (
                interface,
                interface.get_base_data(forcing_HRU=config.get_forcing_HRU(), **load_options),
            )
        interface, data = cache[cache_key]
        temporal = data["temporal_data"]
        static = data["static_data"]
        options = {}
        if exact:
            # Base data normalizes preprocessing aliases to integers. Forecast
            # dependencies and writes use the same canonical station identity.
            codes = _exact_base_data_codes(temporal, config, model, as_of, canonical_codes)
            if not codes:
                return False
            temporal = temporal.loc[temporal["code"].astype(str).isin(codes)]
            static = static.loc[static["code"].astype(str).isin(codes)]
            options = {"issue_date": pd.Timestamp(issue), "verify_issue_date": True}
        return run_single_model(
            interface,
            config,
            model,
            temporal.copy(),
            static,
            data["offset_date_base"],
            data["offset_date_discharge"],
            station_codes=codes,
            recovery_flag=1,
            forecast_writer=writer,
            **options,
        )
    finally:
        if exact:
            initialize_today(previous_date)


def _handoff(path, reference, keys, triggers):
    # The producer alone resolves scheduling. PP receives only current scopes.
    grouped = {}
    for key in keys.values():
        scope = {k: v for k, v in key.items() if k != "model_type"}
        group = tuple(scope.values())
        grouped.setdefault(group, dict(scope, sources=[], triggers=[]))["sources"].append(key)
    for scope in grouped.values():
        if scope["horizon_type"] == "quarter":
            # Monthly triplets may contribute only to an independently current quarter.
            for key in keys.values():
                if (
                    key["horizon_type"] == "month"
                    and key["code"] == scope["code"]
                    and key["date"] == scope["date"]
                    and scope["valid_from"]
                    <= key["valid_from"]
                    <= key["valid_to"]
                    <= scope["valid_to"]
                    and scope["horizon_value"] <= key["horizon_value"] <= scope["horizon_value"] + 2
                ):
                    scope["sources"].append(key)
        scope["triggers"] = [key for key in scope["sources"] if key_tuple(key) in triggers]
    document = dict(
        schema_version=1,
        destination_hash=destination_hash(),
        forecast_date=reference.isoformat(),
        scopes=[scope for scope in grouped.values() if scope["triggers"]],
    )
    path = Path(path)
    fd, temporary = tempfile.mkstemp(dir=path.parent, prefix=".lt-handoff-")
    try:
        with os.fdopen(fd, "w") as stream:
            json.dump(document, stream, allow_nan=False)
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)
    return document


def run_latest(
    reference,
    modes,
    codes,
    client,
    handoff_path,
    *,
    config_factory=None,
    compute=None,
    excluded_issue_dates=(),
):
    from lt_recovery import (
        RecoveryRefused,
        _default_config_factory,
        check_recovery_window,
        check_station_codes,
        member_model_names,
    )
    from lt_schedule_query import NON_OPERATIONAL_MODES
    from lt_utils import prepare_long_forecast_records

    reference = dt.date.fromisoformat(str(reference))
    config_factory = config_factory or _default_config_factory
    summary = dict(recovered=0, protected=0, blocked=0, errors=[])
    keys, triggers = {}, set()
    try:
        codes = check_station_codes(codes)
        for mode in dict.fromkeys(modes):
            if mode in NON_OPERATIONAL_MODES:
                continue
            try:
                config = config_factory(mode)
                members = member_model_names(config)
                if not members:
                    raise ValueError("No configured raw members")
                ordered = [m for m in config.get_model_execution_order() if m in members]
                if set(ordered) != set(members):
                    raise ValueError("Incomplete model execution order")
                plan, mode_keys = [], {}
                for model in ordered:
                    issue = latest_issue(
                        reference,
                        config.get_operational_issue_day(),
                        config.get_forecast_months(model),
                    )
                    if issue in excluded_issue_dates:
                        continue
                    try:
                        check_recovery_window(pd.Timestamp(issue), pd.Timestamp(reference))
                    except RecoveryRefused:
                        summary["blocked"] += 1
                        continue
                    expected = [expected_key(config, model, issue, code) for code in codes]
                    for key in expected:
                        token = key_tuple(key)
                        if token in mode_keys or token in keys:
                            raise ValueError("Duplicate configured raw identities")
                        mode_keys[token] = key
                    plan.append((model, issue, expected))
                # Publish the complete configured source set, never a prefix of
                # whichever API reads happened to succeed before an exception.
                keys.update(mode_keys)
                cache = {}
                for model, issue, expected in plan:
                    try:
                        selected = {}
                        for key in expected:
                            token = key_tuple(key)
                            current = read_exact(client, key)
                            if healthy(current):
                                summary["protected"] += 1
                                if current["flag"] == 1:
                                    triggers.add(token)
                            elif eligible(current):
                                selected[token] = key
                            else:
                                raise ValueError("Unresolved non-recoverable raw result")
                        if not selected:
                            continue
                        ready = {}
                        for token, key in selected.items():
                            try:
                                for dependency in config.get_model_dependencies().get(model, []):
                                    if not healthy(
                                        read_exact(
                                            client,
                                            expected_key(config, dependency, issue, key["code"]),
                                        )
                                    ):
                                        raise ValueError(
                                            "Required dependency is not healthy at this issue"
                                        )
                                ready[token] = key
                            except Exception as error:
                                summary["errors"].append(
                                    f"{mode}/{model}: {type(error).__name__}: {error}"
                                )
                        selected = ready
                        # Empty station lists disable database scoping; never compute them.
                        if not selected:
                            continue
                        selected_codes = [k["code"] for k in selected.values()]
                        delivered = set()

                        def writer(
                            *,
                            forecast_df,
                            model_name,
                            horizon_type,
                            horizon_value,
                            selected=selected,
                            delivered=delivered,
                            mode=mode,
                            model=model,
                            **unused,
                        ):
                            records = prepare_long_forecast_records(
                                forecast_df, model_name, horizon_type, horizon_value
                            )
                            candidates = {}
                            for record in records:
                                token = key_tuple(record)
                                if token not in selected or token in candidates:
                                    raise ValueError(
                                        "Computed output escaped selected raw identities"
                                    )
                                candidates[token] = record
                            ok = True
                            for token, key in selected.items():
                                try:
                                    record = candidates.get(token)
                                    if record is None or not healthy(record):
                                        raise ValueError(
                                            "Selected model produced no usable forecast"
                                        )
                                    current = read_exact(client, key)
                                    if healthy(current):
                                        delivered.add(token)
                                        if current["flag"] == 1:
                                            triggers.add(token)
                                        continue
                                    if not eligible(current):
                                        raise ValueError("Raw eligibility changed before write")
                                    record = preserve_metadata(dict(record, flag=1), current)
                                    write_verified(client, record)
                                    delivered.add(token)
                                    triggers.add(token)
                                    summary["recovered"] += 1
                                except Exception as error:
                                    ok = False
                                    summary["errors"].append(
                                        f"{mode}/{model}: {type(error).__name__}: {error}"
                                    )
                            return ok

                        success = (
                            compute(config, model, issue, selected_codes, writer)
                            if compute
                            else _compute(config, model, issue, selected_codes, writer, cache)
                        )
                        if not success or delivered != set(selected):
                            raise ValueError("Raw recovery incomplete")
                    except Exception as error:
                        summary["errors"].append(f"{mode}/{model}: {type(error).__name__}: {error}")
            except Exception as error:
                summary["errors"].append(f"{mode}: {type(error).__name__}: {error}")
    except Exception as error:
        summary["errors"].append(f"{type(error).__name__}: {error}")
    finally:
        _handoff(handoff_path, reference, keys, triggers)
    return summary


def _plan_exact(issue, planned_modes, permitted_modes, config_factory, *, reference_date=None):
    """Validate the whole exact-date plan before reading any API state."""
    from lt_recovery import member_model_names
    from lt_schedule_query import NON_OPERATIONAL_MODES
    from lt_utils import effective_operational_issue_date, model_scheduled_issue_date

    plan = []
    keys = set()
    input_aliases = {}
    reference = None if reference_date is None else pd.Timestamp(reference_date)
    for mode, targets in planned_modes.items():
        if mode not in permitted_modes or mode in NON_OPERATIONAL_MODES:
            raise ValueError(f"Unsupported exact recovery mode {mode}")
        config = config_factory(mode)
        members = set(member_model_names(config))
        if not targets or not set(targets).issubset(members):
            raise ValueError(f"Invalid raw member scope for mode {mode}")
        ordered = [model for model in config.get_model_execution_order() if model in targets]
        if len(ordered) != len(targets) or set(ordered) != set(targets):
            raise ValueError(f"Invalid execution order for mode {mode}")
        if reference is None:
            issue_day = config.get_operational_issue_day()
            if (
                isinstance(issue_day, bool)
                or int(issue_day) != issue_day
                or not 1 <= issue_day <= 31
            ):
                raise ValueError(f"Invalid configured issue day for {mode}")
            due_day = min(int(issue_day), calendar.monthrange(issue.year, issue.month)[1])
        for model in ordered:
            if reference is None:
                months = config.get_forecast_months(model)
                if not months or any(
                    isinstance(month, bool) or int(month) != month or not 1 <= month <= 12
                    for month in months
                ):
                    raise ValueError(f"Invalid configured forecast months for {mode}/{model}")
                if issue.day != due_day or issue.month not in months:
                    raise ValueError(f"Requested issue is not due for {mode}/{model}")
            else:
                scheduled = model_scheduled_issue_date(config, model, reference)
                effective = effective_operational_issue_date(reference, scheduled)
                if effective is None or effective.date() != issue:
                    raise ValueError(
                        f"Requested issue is not due for {mode}/{model} on {reference_date}"
                    )
            codes = targets[model]
            if (
                not isinstance(codes, (list, tuple))
                or not codes
                or any(
                    not isinstance(code, str) or not code or code != code.strip() for code in codes
                )
                or len(codes) != len(set(codes))
            ):
                raise ValueError(f"Invalid explicit station scope for {mode}/{model}")
            expected = {}
            for input_code in codes:
                code = _forecast_station_code(input_code)
                if input_aliases.setdefault(code, input_code) != input_code:
                    raise ValueError("Conflicting input aliases for the same forecast station")
                key = expected_key(config, model, issue, code)
                token = key_tuple(key)
                if token in keys:
                    raise ValueError("Duplicate configured raw identities")
                keys.add(token)
                expected[token] = (key, input_code)
            plan.append((mode, config, model, expected))
    return plan


def _run_exact_model(mode, config, model, issue, expected, client, compute, summary):
    from lt_utils import prepare_long_forecast_records

    def details(key):
        return {"mode": mode, "member": model, **key}

    selected = {}
    input_codes = []
    for token, (key, input_code) in expected.items():
        try:
            current = read_exact(client, key)
            if healthy(current):
                summary["verified_sources"].append(details(key))
                summary["protected"] += 1
                continue
            if not eligible(current):
                raise ValueError("Existing unusable raw forecast is protected")
            missing_dependencies = [
                dependency
                for dependency in config.get_model_dependencies().get(model, [])
                if not healthy(
                    read_exact(client, expected_key(config, dependency, issue, key["code"]))
                )
            ]
            if missing_dependencies:
                summary["pending"].append(
                    {
                        **details(key),
                        "reason": f"Required members missing: {', '.join(missing_dependencies)}",
                    }
                )
            else:
                selected[token] = key
                input_codes.append(input_code)
        except Exception as error:
            summary["errors"].append({**details(key), "reason": str(error)})
    if not selected:
        return

    finished = set()

    def writer(*, forecast_df, model_name, horizon_type, horizon_value, **unused):
        records = prepare_long_forecast_records(
            forecast_df, model_name, horizon_type, horizon_value
        )
        candidates = {}
        for record in records:
            token = key_tuple(record)
            if token not in selected or token in candidates or token in finished:
                raise ValueError("Computed output escaped selected raw identities")
            candidates[token] = record
        failed = False
        for token, key in selected.items():
            record = candidates.get(token)
            if record is None or record.get("flag") == 2 or not healthy(record):
                continue
            try:
                current = read_exact(client, key)
                if healthy(current):
                    summary["protected"] += 1
                elif eligible(current):
                    write_verified(client, preserve_metadata(dict(record, flag=1), current))
                    summary["recovered"] += 1
                else:
                    raise ValueError("Raw eligibility changed before write")
                summary["verified_sources"].append(details(key))
            except Exception as error:
                failed = True
                summary["errors"].append({**details(key), "reason": str(error)})
            finished.add(token)
        return not failed and set(selected) == finished

    try:
        success = compute(config, model, issue, input_codes, writer)
    except WeatherNotReady:
        summary["pending"].extend(
            {**details(key), "reason": "Verified weather unavailable"}
            for token, key in selected.items()
            if token not in finished
        )
        return
    except Exception as error:
        unfinished = [key for token, key in selected.items() if token not in finished]
        if unfinished:
            summary["errors"].extend({**details(key), "reason": str(error)} for key in unfinished)
        else:
            summary["errors"].append({"mode": mode, "member": model, "reason": str(error)})
        return
    if (
        not success
        and set(selected) == finished
        and not any(e["mode"] == mode and e["member"] == model for e in summary["errors"])
    ):
        summary["errors"].append(
            {"mode": mode, "member": model, "reason": "Compute reported an execution failure"}
        )
    for token, key in selected.items():
        if token not in finished:
            summary["pending"].append(
                {**details(key), "reason": "Required inputs or result missing"}
            )


def run_exact_issue(
    issue: dt.date,
    planned_modes,
    client,
    *,
    lease,
    permitted_modes,
    weather_request: WeatherReadRequest | None = None,
    reference_date: dt.date | None = None,
    config_factory=None,
    compute=None,
):
    """Recover exact raw LT keys within one verified forcing and writer lease.

    planned_modes maps each due configured mode to member lists of configured
    input station aliases. Verified forecast keys use canonical API codes.
    The caller supplies permitted deployment modes, configured station scope,
    and a context manager covering the verified weather snapshot and all
    competing forecast writes. A captured operating date lets scheduled recovery
    reuse that day's verified weather and runoff with the effective stored issue.
    Without it, the requested issue must be the nominal date. Built-in compute
    requires a weather request for its input date. The caller owns the same-day
    retry window.
    Verified source identities are returned for a separate exact PP authorizer.
    """
    from lt_recovery import _default_config_factory

    if type(issue) is not dt.date or not planned_modes:
        raise ValueError("An explicit issue date and nonempty mode plan are required")
    if reference_date is not None and type(reference_date) is not dt.date:
        raise ValueError("The captured operating date must be a calendar date")
    summary = {
        "status": "complete",
        "issue_date": issue.isoformat(),
        "destination_hash": destination_hash(),
        "recovered": 0,
        "protected": 0,
        "verified_sources": [],
        "pending": [],
        "errors": [],
    }
    if (
        os.getenv("SAPPHIRE_TEST_ENV", "").lower() == "true"
        or os.getenv("LT_FAILED_ISSUE_RECOVERY_ENABLED", "true").lower() == "false"
    ):
        return {**summary, "status": "disabled"}
    if os.getenv("SAPPHIRE_API_ENABLED", "true").lower() != "true" or client is None:
        return {**summary, "status": "error", "errors": [{"reason": "Exact recovery requires API"}]}

    plan = _plan_exact(
        issue,
        planned_modes,
        set(permitted_modes),
        config_factory or _default_config_factory,
        reference_date=reference_date,
    )
    cache = {}
    if compute is None:
        _require_weather_request(weather_request, issue, reference_date)

        def compute(config, model, issue, codes, writer):
            return _compute(
                config,
                model,
                issue,
                codes,
                writer,
                cache,
                exact=True,
                weather_request=weather_request,
                reference_date=reference_date,
            )

    with lease:
        for mode, config, model, expected in plan:
            _run_exact_model(mode, config, model, issue, expected, client, compute, summary)
    if summary["errors"]:
        summary["status"] = "error"
    elif summary["pending"]:
        summary["status"] = "pending"
    return summary


@contextmanager
def _exact_cli_lease(request, backend):
    from forecast_write_lease import forecast_write_lease

    with (
        forecast_write_lease(required=True, wait=False),
        request.reader(request.issue_date, backend=backend),
    ):
        yield


def _exact_cli_stations(stations, configured):
    scope = {_forecast_station_code(code): code for code in stations}
    if len(scope) != len(stations) or not set(stations).issubset(configured):
        raise ValueError("Exact LT recovery requires unique configured station codes")
    for code in configured - set(stations):
        try:
            canonical = _forecast_station_code(code)
        except ValueError:
            continue
        if canonical in scope:
            raise ValueError("Configured station aliases overlap the exact LT scope")
    return set(scope)


def _run_exact_cli(args, load_environment, build_postprocessing_client):
    from forecast_write_lease import ForecastWriteBusy
    from lt_recovery import RecoveryError

    reference, issue = args.forecast_date, args.issue_date
    weather_issue = os.getenv("SAPPHIRE_RECAP_WEATHER_ISSUE_DATE")
    weather_last_day = os.getenv("SAPPHIRE_RECAP_WEATHER_LAST_DAY", "")
    empty = {
        "reference_date": reference.isoformat(),
        "issue_date": issue.isoformat(),
        "destination_hash": destination_hash(),
        "recovered": 0,
        "protected": 0,
        "verified_sources": [],
        "pending": [],
        "errors": [],
    }
    try:
        load_environment()
    except (OSError, ValueError, IndexError):
        return {**empty, "status": "error", "errors": [{"reason": "Cannot load LT configuration"}]}

    empty["destination_hash"] = destination_hash()
    if (
        os.getenv("SAPPHIRE_TEST_ENV", "").lower() == "true"
        or os.getenv("LT_FAILED_ISSUE_RECOVERY_ENABLED", "true").lower() == "false"
    ):
        return {**empty, "status": "disabled"}

    if os.getenv("SAPPHIRE_API_ENABLED", "true").lower() != "true":
        return {
            **empty,
            "status": "error",
            "errors": [{"reason": "Exact LT recovery requires API"}],
        }

    try:
        from data_interface import _api_client
        from run_forecast import _read_station_codes

        if requested_weather_issue(weather_issue, reference) is None:
            raise ValueError("Exact LT recovery requires explicitly dated Recap weather")
        # Match the scheduled control-member window used by the operational gateway.
        ml_models = os.getenv("ieasyhydroforecast_available_ML_models", "").split(",")
        imputed = (
            "ARIMA" not in ml_models
            and os.getenv("SAPPHIRE_ML_IMPUTE_LAST_WEATHER_DAY", "true").lower() == "true"
        )
        end = reference + dt.timedelta(days=10 if imputed else 11)
        if weather_last_day != end.isoformat():
            raise ValueError("Exact LT recovery requires the scheduled Recap weather coverage")
        modes = {
            mode.strip()
            for mode in os.getenv("ieasyhydroforecast_ml_long_term_supported_modes", "").split(",")
            if mode.strip()
        }
        if args.mode not in modes:
            raise ValueError("Unsupported exact LT mode")
        station_keys = _exact_cli_stations(args.stations, set(_read_station_codes()))
        request = WeatherReadRequest(
            reference, reference - dt.timedelta(days=1), end, args.stations
        )
        backend = api_weather_backend(_api_client("preprocessing").base_url)
        result = run_exact_issue(
            issue,
            {args.mode: {args.member: args.stations}},
            build_postprocessing_client(),
            lease=_exact_cli_lease(request, backend),
            permitted_modes=modes,
            weather_request=request,
            reference_date=reference,
        )
    except ForecastWriteBusy:
        return {**empty, "status": "pending", "pending": [{"reason": "Forecast writer busy"}]}
    except WeatherNotReady:
        return {
            **empty,
            "status": "pending",
            "pending": [{"reason": "Verified weather unavailable"}],
        }
    except (ImportError, KeyError, OSError, RecoveryError, TypeError):
        return {
            **empty,
            "status": "error",
            "errors": [{"reason": "LT configuration or API unavailable"}],
        }
    except ValueError as error:
        return {**empty, "status": "error", "errors": [{"reason": str(error)}]}

    if result["status"] == "complete":
        sources = result["verified_sources"]
        expected = {(args.mode, args.member, issue.isoformat(), code) for code in station_keys}
        verified = {
            (source["mode"], source["member"], source["date"], source["code"]) for source in sources
        }
        if len(sources) != len(expected) or verified != expected:
            return {
                **empty,
                "status": "error",
                "errors": [{"reason": "Exact LT evidence incomplete"}],
            }
    return {"reference_date": reference.isoformat(), **result}


def main():
    import setup_library as sl
    from lt_recovery import build_postprocessing_client

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--forecast-date", required=True, type=dt.date.fromisoformat)
    parser.add_argument(
        "--exclude-issue-date", action="append", type=dt.date.fromisoformat, default=[]
    )
    operation = parser.add_mutually_exclusive_group(required=True)
    operation.add_argument("--handoff")
    operation.add_argument("--exact", action="store_true")
    parser.add_argument("--issue-date", type=dt.date.fromisoformat)
    parser.add_argument("--mode")
    parser.add_argument("--member")
    parser.add_argument("--stations", nargs="+")
    args = parser.parse_args()
    exact_options = (args.issue_date, args.mode, args.member, args.stations)
    if args.exact:
        if not all(exact_options) or args.exclude_issue_date:
            parser.error(
                "--exact requires --issue-date, --mode, --member and --stations without exclusions"
            )
        args.stations = tuple(args.stations)
        with redirect_stdout(sys.stderr):
            result = _run_exact_cli(args, sl.load_environment, build_postprocessing_client)
        print(json.dumps(result, allow_nan=False, separators=(",", ":")))
        return {"complete": 0, "pending": 3}.get(result["status"], 1)
    if any(option is not None for option in exact_options):
        parser.error("Exact LT options require --exact")
    sl.load_environment()
    if os.getenv("SAPPHIRE_API_ENABLED", "true").lower() != "true":
        parser.error("Latest LT recovery requires the API")
    modes = [
        m.strip()
        for m in os.getenv("ieasyhydroforecast_ml_long_term_supported_modes", "").split(",")
        if m.strip()
    ]
    if not modes:
        parser.error("No configured long-term modes")
    station_path = (
        Path(os.environ["ieasyforecast_configuration_path"])
        / os.environ["ieasyforecast_config_file_station_selection"]
    )
    codes = [str(code) for code in json.loads(station_path.read_text()).get("stationsID", [])]
    result = run_latest(
        args.forecast_date,
        modes,
        codes,
        build_postprocessing_client(),
        args.handoff,
        excluded_issue_dates=args.exclude_issue_date,
    )
    print(json.dumps(result))
    return int(bool(result["errors"]))


if __name__ == "__main__":
    raise SystemExit(main())
