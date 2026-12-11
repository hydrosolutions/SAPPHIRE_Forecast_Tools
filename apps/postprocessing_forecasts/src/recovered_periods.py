"""Bounded, private-audit-driven period repair after verified DAY recovery.

Only recovered issue dates that are actual period boundaries are eligible.
Individual period records with finite medians are protected; affected ensembles
are recomputed with their new members. An audit is acknowledged only after
strict API read-back. Local locks do not provide server-side compare-and-swap.
"""

import contextlib
import datetime as dt
import fcntl
import hashlib
import json
import math
import os
import tempfile
import time
from collections.abc import Mapping
from pathlib import Path

import pandas as pd
from src import api_writer, data_reader, ensemble_calculator

VALUES = ("forecasted_discharge", "q05", "q25", "q75", "q95")
MODELS = ("TFT", "TIDE", "TSMIXER")
_INCOMPLETE_EXACT_MEMBER = object()


def _finite(row):
    return all(
        not isinstance(row.get(k), bool) and pd.notna(row.get(k)) and math.isfinite(float(row[k]))
        for k in VALUES
    )


def _members(value):
    if not isinstance(value, str) or not value.strip():
        return set()
    return {part.strip().upper() for part in value.split(",") if part.strip()}


def _protect_members(existing, replacement):
    if existing.empty:
        return
    before = _members(existing.iloc[0].get("composition"))
    after = _members(replacement.iloc[0].get("composition"))
    if not before or not before.issubset(after):
        raise RuntimeError("Existing ensemble membership cannot be safely preserved")


def _identity(state):
    identity = [
        os.getenv("SAPPHIRE_API_URL", "http://localhost:8000"),
        state["issue_date"],
        state["model"],
        state["code"],
    ]
    return hashlib.sha256(json.dumps(identity).encode()).hexdigest()


def _ack(path, state, horizon, reason):
    state["pending_horizons"] = [h for h in state["pending_horizons"] if h != horizon]
    state["period_rebuild_pending"] = bool(state["pending_horizons"])
    state.setdefault("period_rebuild_results", {})[horizon] = reason
    _save_state(path, state)


def _save_state(path, state):
    fd, temporary = tempfile.mkstemp(dir=path.parent, prefix=".period-recovery-")
    try:
        with os.fdopen(fd, "w") as stream:
            json.dump(state, stream, allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def _check_deadline(deadline):
    if time.monotonic() >= deadline:
        raise RuntimeError("Period recovery deadline exceeded")


def _read(client, config, issue, code, model, forecast_date, deadline):
    _check_deadline(deadline)
    status, frame, reason = data_reader.read_combined_period_forecasts_for_recovery(
        client, [code], model, config.name, issue, issue, forecast_date, total_deadline=deadline
    )
    if status not in (data_reader.RECOVERY_STATUS_COMPLETE, data_reader.RECOVERY_STATUS_EMPTY):
        raise RuntimeError(f"Period read blocked: {reason}")
    if frame is None or len(frame) > 1:
        raise RuntimeError("Ambiguous period read")
    if not frame.empty:
        row = frame.iloc[0]
        target = issue + dt.timedelta(days=1)
        if (
            pd.Timestamp(row["date"]) != pd.Timestamp(issue)
            or pd.Timestamp(row["target"]) != pd.Timestamp(target)
            or row["code"] != code
            or str(row["model_type"]).upper() != model.upper()
            or row["horizon_type"] != ("decade" if config.name == "decad" else "pentad")
            or row["horizon_value"] != data_reader._period_in_month_for_date(target, config.name)
            or row["horizon_in_year"] != data_reader._period_in_year_for_date(target, config.name)
        ):
            raise RuntimeError("Period response identity does not match recovered boundary")
    return frame


def _repair(config, issue, code, models, forecast_date, client, deadline):
    # Strict reads distinguish confirmed absence from an unavailable API.
    existing = {
        m: _read(client, config, issue, code, m, forecast_date, deadline)
        for m in (*MODELS, "NE", "EM")
    }
    # Use bounded strict snapshots exclusively: the ordinary reader loads a
    # whole year and tolerates outages, neither suitable for recovery writes.
    strict_members = []
    for model in MODELS:
        _check_deadline(deadline)
        status, daily, reason = data_reader.read_day_forecasts_for_recovery(
            client, [code], model, issue, issue, forecast_date, total_deadline=deadline
        )
        if status not in (data_reader.RECOVERY_STATUS_COMPLETE, data_reader.RECOVERY_STATUS_EMPTY):
            raise RuntimeError(f"DAY source read blocked: {reason}")
        if daily is None:
            raise RuntimeError("DAY source response missing")
        if not daily.empty:
            strict_members.append(data_reader._normalize_ml_forecasts(daily, model, config.name))
    _check_deadline(deadline)
    status, lr, reason = data_reader.read_lr_forecasts_for_recovery(
        client, [code], config.name, issue, issue, forecast_date, total_deadline=deadline
    )
    if status not in (data_reader.RECOVERY_STATUS_COMPLETE, data_reader.RECOVERY_STATUS_EMPTY):
        raise RuntimeError(f"LR source read blocked: {reason}")
    if lr is None:
        raise RuntimeError("LR source response missing")
    if not lr.empty:
        strict_members.append(data_reader._normalize_lr_forecasts(lr, config.name)[0])
    if not strict_members:
        raise RuntimeError("No strictly verified period members")
    members = pd.concat(strict_members, ignore_index=True)
    if (
        members.empty
        or not (pd.to_datetime(members["date"]) == pd.Timestamp(issue)).all()
        or not (members["code"] == code).all()
    ):
        raise RuntimeError("Strict period sources escaped recovered date/station scope")
    members["model_short"] = members["model_short"].str.upper()
    members = members[members.model_short.isin((*MODELS, "LR"))].copy()
    if members.duplicated(["date", "code", "model_short"]).any():
        raise RuntimeError("Duplicate period members")
    writes = []
    for model in MODELS:
        raw = existing[model]
        selected = members[members.model_short == model]
        # Protect all existing finite individual medians, including legacy rows
        # without quantiles. Use the persisted values as ensemble members.
        protected = not raw.empty and pd.notna(raw.iloc[0]["forecasted_discharge"])
        if protected:
            if selected.empty:
                row = raw.iloc[0].to_dict()
                row.update(model_short=model, date=pd.Timestamp(issue))
                row[config.period_col] = row["horizon_in_year"]
                row[config.period_in_month_col] = row["horizon_value"]
                members = pd.concat([members, pd.DataFrame([row])], ignore_index=True)
            else:
                for column in VALUES:
                    members.loc[selected.index, column] = raw.iloc[0].get(column)
        elif model in models:
            if len(selected) != 1 or not _finite(selected.iloc[0]):
                raise RuntimeError("Recovered individual period forecast incomplete")
            writes.append(selected)
    members = config.neural_ensemble_func(members)
    ne = members[members.model_short == "NE"]
    if len(ne) != 1 or not _finite(ne.iloc[0]):
        raise RuntimeError("Recovered neural ensemble incomplete")
    _protect_members(existing["NE"], ne)
    writes.append(ne)
    _check_deadline(deadline)
    skills = data_reader._read_skill_metrics_api(config.name, codes=[code], strict=True)
    if skills is None:
        raise RuntimeError("Skill read failed")
    if not skills.empty:
        # The API preserves TiDE/TSMixer spelling; period member identities are
        # uppercase. Normalize both sides of the case-sensitive skill merge.
        skills = skills.copy()
        skills["model_short"] = skills["model_short"].str.upper()
        output, _ = ensemble_calculator.create_ensemble_forecasts(
            forecasts=members,
            skill_stats=skills,
            period_col=config.period_col,
            period_in_month_col=config.period_in_month_col,
            get_period_in_month_func=config.get_period_func,
        )
        em = output[output.model_short == "EM"]
        if not em.empty:
            if len(em) != 1 or not _finite(em.iloc[0]):
                raise RuntimeError("Recovered skilled ensemble incomplete")
            _protect_members(existing["EM"], em)
            writes.append(em)
        elif not existing["EM"].empty:
            raise RuntimeError("Existing EM cannot be safely rebuilt")
    elif not existing["EM"].empty:
        raise RuntimeError("Existing EM cannot be rebuilt without skills")
    joint = pd.concat(writes, ignore_index=True)
    if (
        not (pd.to_datetime(joint.date) == pd.Timestamp(issue)).all()
        or not (joint.code == code).all()
        or not joint.apply(_finite, axis=1).all()
    ):
        raise RuntimeError("Invalid recovery write scope or values")
    if time.monotonic() >= deadline:
        raise RuntimeError("Period recovery deadline exceeded")
    if api_writer._write_combined_forecast_to_api(joint, config.name) is not True:
        raise RuntimeError("Period API writer did not confirm success")
    for _, row in joint.iterrows():
        persisted = _read(client, config, issue, code, row.model_short, forecast_date, deadline)
        if len(persisted) != 1 or any(
            pd.isna(persisted.iloc[0].get(k))
            or not math.isclose(
                float(persisted.iloc[0][k]), float(row[k]), rel_tol=1e-9, abs_tol=1e-9
            )
            for k in VALUES
        ):
            raise RuntimeError("Period read-back did not verify every value")
        if row.model_short in ("NE", "EM") and (
            persisted.iloc[0].get("composition") != row.get("composition")
        ):
            raise RuntimeError("Ensemble composition read-back mismatch")


def _read_exact_member(client, config, issue, code, model, deadline):
    """Return an exact aggregate or distinguish incomplete data from confirmed absence."""
    _check_deadline(deadline)
    if model == "LR":
        status, raw, reason = data_reader.read_lr_forecasts_for_recovery(
            client, [code], config.name, issue, issue, issue, total_deadline=deadline
        )
    else:
        status, raw, reason = data_reader.read_day_forecasts_for_recovery(
            client, [code], model, issue, issue, issue, total_deadline=deadline
        )
    if status not in (data_reader.RECOVERY_STATUS_COMPLETE, data_reader.RECOVERY_STATUS_EMPTY):
        raise RuntimeError(f"{model} source read blocked: {reason}")
    if raw is None:
        raise RuntimeError(f"{model} source response missing")
    if raw.empty:
        return None

    if model == "LR":
        frame, _ = data_reader._normalize_lr_forecasts(raw, config.name)
        if len(frame) != 1:
            return _INCOMPLETE_EXACT_MEMBER
        median = frame.iloc[0]["forecasted_discharge"]
        if pd.isna(median) or not math.isfinite(float(median)):
            return _INCOMPLETE_EXACT_MEMBER
    else:
        targets = pd.date_range(pd.Timestamp(issue) + dt.timedelta(days=1), periods=11)
        if (
            len(raw) != len(targets)
            or set(pd.to_datetime(raw["target"])) != set(targets)
            or not raw["flag"].isin((0, 4)).all()
            or not raw.apply(_finite, axis=1).all()
        ):
            return _INCOMPLETE_EXACT_MEMBER
        frame = data_reader._normalize_ml_forecasts(raw, model, config.name)
        if len(frame) != 1 or not _finite(frame.iloc[0]):
            return _INCOMPLETE_EXACT_MEMBER

    frame = frame.copy()
    frame["model_short"] = frame["model_short"].str.upper()
    row = frame.iloc[0]
    if row["code"] != code or row["date"] != pd.Timestamp(issue) or row["model_short"] != model:
        raise RuntimeError("Exact source escaped the planned issue, station or model")
    return frame


def _virtual_json_object(pairs):
    """Invalidate repeated keys without rejecting unrelated station definitions."""
    result = {}
    for key, value in pairs:
        result[key] = None if key in result else value
    return result


def _read_exact_virtual_instructions():
    filename = os.getenv("ieasyforecast_virtual_stations")
    if not filename:
        return {}
    config_dir = Path(os.getenv("ieasyforecast_configuration_path", ""))
    try:
        with (config_dir / filename).open() as stream:
            document = json.load(stream, object_pairs_hook=_virtual_json_object)
    except (OSError, ValueError) as error:
        raise ValueError("Cannot read virtual station configuration") from error
    instructions = document.get("virtualStations") if isinstance(document, dict) else None
    if not isinstance(instructions, dict):
        raise ValueError("Invalid virtualStations configuration")
    return instructions


def _ordered_exact_virtual_rules(instructions, codes):
    order = {station: position for position, station in enumerate(instructions)}
    snapshot = {}

    def validate(station):
        rule = instructions[station]
        if not isinstance(rule, dict) or rule.get("combinationFunction") != "sum":
            raise ValueError(f"Invalid virtual station sum instruction for {station!r}")
        weights = rule.get("weightByStation")
        if not isinstance(weights, dict) or not weights:
            raise ValueError(f"Missing virtual station contributor weights for {station!r}")
        for contributor, weight in weights.items():
            if (
                not contributor
                or contributor.strip() != contributor
                or type(weight) not in (int, float)
                or not math.isfinite(weight)
                or weight < 0
            ):
                raise ValueError(f"Invalid virtual station contributor or weight for {station!r}")
            if contributor in order:
                if order[contributor] >= order[station]:
                    raise ValueError(
                        f"Virtual station {station!r} refers to itself or a later rule"
                    )
                if contributor not in snapshot:
                    validate(contributor)
        snapshot[station] = rule

    for code in codes:
        if code in instructions and code not in snapshot:
            validate(code)
    return snapshot


def _read_exact_virtual_selection(config):
    config_dir = Path(os.getenv("ieasyforecast_configuration_path", ""))
    try:
        with (config_dir / os.getenv(config.station_selection_env, "")).open() as stream:
            selection = json.load(stream, object_pairs_hook=_virtual_json_object)
    except (OSError, ValueError) as error:
        raise ValueError(
            f"Cannot read {config.name} station selection for virtual recovery"
        ) from error
    stations = selection.get("stationsID") if isinstance(selection, dict) else None
    if not isinstance(stations, (list, dict)) or any(
        type(station) not in (str, int) for station in stations
    ):
        raise ValueError(f"Invalid {config.name} station selection for virtual recovery")
    return frozenset(str(station) for station in stations)


def _load_exact_virtual_config(config, code):
    """Snapshot the target's ordered rules and the horizon's selected stations."""
    snapshot = _ordered_exact_virtual_rules(_read_exact_virtual_instructions(), (code,))
    if not snapshot:
        return {}, frozenset()
    selected_stations = _read_exact_virtual_selection(config)
    return (snapshot, selected_stations) if code in selected_stations else ({}, frozenset())


def plan_exact_issue_capabilities(config, day_models):
    """Resolve eligible DAY inputs for each selected station before replay.

    The DAY roster maps supported model names to their exact forecast keys.
    A model is eligible at a selected virtual station if its own DAY key is
    planned or all weighted contributors are available for that model. Native
    contributor keys have to be selected for this horizon. Earlier virtual
    stations may supply calculated inputs without appearing in the selection.
    """
    from postprocessing_operational import _read_station_codes

    if config.name not in ("pentad", "decad"):
        raise ValueError("Exact period planning requires a short-term forecast horizon")
    if not isinstance(day_models, Mapping) or not day_models.keys() <= set(MODELS):
        raise ValueError("Invalid exact DAY capability roster")
    direct = {}
    for model, codes in day_models.items():
        if not isinstance(codes, (list, tuple)) or any(type(code) is not str for code in codes):
            raise ValueError("Exact DAY capability requires string station codes")
        direct[model] = set(codes)
        if len(direct[model]) != len(codes):
            raise ValueError("Duplicate station in exact DAY capability roster")

    selected = _read_exact_virtual_selection(config)
    ordinary = _read_station_codes(config)
    if len(ordinary) != len(selected) or set(ordinary) != selected:
        raise ValueError("Ordinary station selection is inconsistent for exact period planning")
    instructions = _ordered_exact_virtual_rules(_read_exact_virtual_instructions(), ordinary)
    codes = set(selected).union(*direct.values(), instructions)
    for rule in instructions.values():
        codes.update(rule["weightByStation"])
    numeric_codes = {}
    for code in codes:
        if not code or code.strip() != code or not code.isprintable():
            raise ValueError("Invalid station code for exact period planning")
        if code.isascii() and code.isdecimal():
            numeric = code.lstrip("0") or "0"
            if numeric_codes.setdefault(numeric, code) != code:
                raise ValueError("Ambiguous padded station aliases for exact period planning")

    roster = {}
    for model in sorted(direct):
        available = direct[model].intersection(selected)
        for station, rule in instructions.items():
            if rule["weightByStation"].keys() <= available:
                available.add(station)
        for station in selected.intersection(available):
            roster.setdefault(station, []).append(model)
    return {station: tuple(roster[station]) for station in sorted(roster)}


def _read_exact_virtual_member(
    client, config, issue, code, model, deadline, instructions, selected_stations
):
    """Resolve complete contributors using the standard weighting at each virtual station."""
    import setup_library as sl

    sources = {}

    def resolve(station):
        if station in sources:
            return sources[station]
        # The caller already checked the target. Scheduled raw reads include only selected stations.
        member = None
        if station != code and station in selected_stations:
            member = _read_exact_member(client, config, issue, station, model, deadline)
        if member is not None:
            sources[station] = (
                member
                if member is not _INCOMPLETE_EXACT_MEMBER and _finite(member.iloc[0])
                else None
            )
            return sources[station]

        rule = instructions.get(station)
        sources[station] = None
        if rule is not None:
            contributors = [resolve(contributor) for contributor in rule["weightByStation"]]
            if all(frame is not None for frame in contributors):
                _check_deadline(deadline)
                combined = sl.calculate_virtual_stations_data(
                    pd.concat(contributors, ignore_index=True), instructions={station: rule}
                )
                weighted = combined.loc[combined["code"].eq(station)]
                if len(weighted) > 1:
                    raise RuntimeError("Ambiguous exact virtual member")
                if len(weighted) == 1 and _finite(weighted.iloc[0]):
                    sources[station] = weighted
        return sources[station]

    return resolve(code)


def _exact_destination(frame, model, expected, allow_empty):
    if frame.empty:
        return "writable"
    row = frame.iloc[0]
    if _finite(row) and (model not in ("NE", "EM") or _members(row["composition"]) == expected):
        return "healthy"
    if allow_empty and row[list(VALUES)].isna().all() and not _members(row["composition"]):
        return "writable"
    return "protected"


def _build_exact_product(config, issue, code, model, members, deadline):
    """Apply the standard aggregation rules to the complete planned source set."""
    if model == "NE":
        members = config.neural_ensemble_func(members)
    elif model == "EM":
        _check_deadline(deadline)
        skills = data_reader._read_skill_metrics_api(config.name, codes=[code], strict=True)
        if skills is None:
            raise RuntimeError("Skill read failed")
        if skills.empty:
            return None
        skills = skills.copy()
        skills["model_short"] = skills["model_short"].str.upper()
        skills = skills.loc[
            skills["code"].eq(code)
            & pd.to_numeric(skills[config.period_col], errors="coerce").eq(
                data_reader._period_in_year_for_date(issue + dt.timedelta(days=1), config.name)
            )
        ]
        if skills.empty:
            return None
        members, _ = ensemble_calculator.create_ensemble_forecasts(
            forecasts=members,
            skill_stats=skills,
            period_col=config.period_col,
            period_in_month_col=config.period_in_month_col,
            get_period_in_month_func=config.get_period_func,
        )
    return members.loc[members["model_short"].eq(model)]


def plan_exact_issue_members(
    config, issue, code, expected_ml_models, *, client, budget_seconds=300
):
    """Return exact product membership from verified sources for one configured station.

    Call after the scheduled LR and exact DAY attempts. The caller supplies the
    configured ML capabilities for this station, including computable virtual
    members. Return None while one of those expected sources is incomplete.
    LR contributes only to EM, which may qualify using skilled ML alone.
    """
    from postprocessing_operational import _read_station_codes

    boundary_checks = {
        "pentad": data_reader._is_pentad_boundary,
        "decad": data_reader._is_decad_boundary,
    }
    if (
        type(issue) is not dt.date
        or config.name not in boundary_checks
        or not boundary_checks[config.name](issue)
    ):
        raise ValueError("Issue is not a boundary for the requested horizon")
    if code not in _read_station_codes(config):
        raise ValueError("Station is outside the configured horizon")
    if not math.isfinite(budget_seconds) or budget_seconds <= 0:
        raise ValueError("Recovery budget must be finite and positive")

    expected = sorted(set(expected_ml_models))
    if not set(expected).issubset(MODELS):
        raise ValueError("Unsupported exact ML source")
    if not expected:
        return {}

    deadline = time.monotonic() + min(budget_seconds, 300)
    instructions, selected = _load_exact_virtual_config(config, code)
    sources = {}
    for model in (*expected, "LR"):
        member = _read_exact_member(client, config, issue, code, model, deadline)
        if member is None and instructions:
            member = _read_exact_virtual_member(
                client, config, issue, code, model, deadline, instructions, selected
            )
        if member is None or member is _INCOMPLETE_EXACT_MEMBER:
            if model != "LR":
                return None
        else:
            sources[model] = member

    planned = {model: (model,) for model in expected}
    for model, source_models in (("NE", expected), ("EM", list(sources))):
        inputs = pd.concat(
            [sources[source_model] for source_model in source_models], ignore_index=True
        )
        frame = _build_exact_product(config, issue, code, model, inputs, deadline)
        if frame is not None and not frame.empty:
            if len(frame) != 1 or not _finite(frame.iloc[0]):
                raise RuntimeError("Invalid exact ensemble membership")
            planned[model] = tuple(sorted(_members(frame.iloc[0]["composition"])))
    return planned


def repair_exact_issue(
    config,
    issue: dt.date,
    code: str,
    *,
    planned_members,
    client,
    write_lock,
    approved_empty_models=(),
    budget_seconds=300,
):
    """Fill specifically authorized derived keys for one issue, horizon and station.

    planned_members maps each required destination model to its exact source
    membership. Individual outputs require their own DAY member only. NE can
    use configured DAY members, and EM can also use a planned LR source. The
    caller owns destination eligibility and membership. A configured virtual
    member with no direct data needs complete verified inputs derived from
    the deployment's virtual rules and selected source stations.

    The caller supplies a context manager for the shared forecast-write lock
    (or retains that lock around this call). The client must read the same API
    deployment used by the configured writer. All destination reads, writes,
    and readbacks run under this lock; the API does not offer compare-and-swap.
    """
    if type(issue) is not dt.date or not isinstance(code, str) or not code or code.strip() != code:
        raise ValueError("An exact issue date and station code are required")
    boundary_checks = {
        "pentad": data_reader._is_pentad_boundary,
        "decad": data_reader._is_decad_boundary,
    }
    if config.name not in boundary_checks or not boundary_checks[config.name](issue):
        raise ValueError("Issue is not a boundary for the requested horizon")
    if not planned_members or not set(planned_members).issubset((*MODELS, "NE", "EM")):
        raise ValueError("An explicit supported destination model scope is required")
    allowed_empty = set(approved_empty_models)
    if not allowed_empty.issubset(planned_members):
        raise ValueError("Approved empty models must belong to the explicit destination scope")
    planned_members = {model: set(members) for model, members in planned_members.items()}
    for model, members in planned_members.items():
        allowed = (*MODELS, "LR") if model == "EM" else MODELS
        if (
            not members
            or not members.issubset(allowed)
            or (model in MODELS and members != {model})
            or (model == "EM" and len(members) < 2)
        ):
            raise ValueError(f"Invalid source scope for {model}")
    if not math.isfinite(budget_seconds) or budget_seconds <= 0:
        raise ValueError("Recovery budget must be finite and positive")
    summary = {"status": "complete", "written": [], "healthy": [], "pending": {}, "errors": {}}
    if (
        os.getenv("SAPPHIRE_TEST_ENV", "").lower() == "true"
        or os.getenv("ML_FAILED_ISSUE_RECOVERY_ENABLED", "true").lower() == "false"
    ):
        return {**summary, "status": "disabled"}

    deadline = time.monotonic() + min(budget_seconds, 300)
    sources = {}
    virtual_config = None
    with write_lock:
        for model, expected in planned_members.items():
            try:
                existing = _read(client, config, issue, code, model, issue, deadline)
                state = _exact_destination(existing, model, expected, model in allowed_empty)
                if state == "healthy":
                    summary["healthy"].append(model)
                    continue
                if state == "protected":
                    summary["pending"][model] = "existing record cannot be safely replaced"
                    continue

                for member in sorted(expected):
                    if member not in sources:
                        try:
                            sources[member] = _read_exact_member(
                                client, config, issue, code, member, deadline
                            )
                            if sources[member] is _INCOMPLETE_EXACT_MEMBER:
                                sources[member] = None
                            elif sources[member] is None:
                                if virtual_config is None:
                                    try:
                                        virtual_config = _load_exact_virtual_config(config, code)
                                    except Exception as error:
                                        virtual_config = error
                                if isinstance(virtual_config, Exception):
                                    raise virtual_config
                                instructions, selected_stations = virtual_config
                                if instructions:
                                    sources[member] = _read_exact_virtual_member(
                                        client,
                                        config,
                                        issue,
                                        code,
                                        member,
                                        deadline,
                                        instructions,
                                        selected_stations,
                                    )
                        except Exception as error:
                            sources[member] = error
                    if isinstance(sources[member], Exception):
                        raise sources[member]
                missing = sorted(member for member in expected if sources[member] is None)
                if missing:
                    summary["pending"][model] = f"incomplete sources: {', '.join(missing)}"
                    continue
                inputs = pd.concat(
                    [sources[member] for member in sorted(expected)], ignore_index=True
                )
                frame = _build_exact_product(config, issue, code, model, inputs, deadline)
                if frame is None or frame.empty:
                    summary["pending"][model] = "planned product or required skill unavailable"
                    continue
                if len(frame) != 1:
                    raise RuntimeError("Ambiguous exact product")
                row = frame.iloc[0]
                if model in ("NE", "EM") and _members(row.get("composition")) != expected:
                    summary["pending"][model] = "ensemble is missing planned members or skill"
                    continue
                target = issue + dt.timedelta(days=1)
                if (
                    row["code"] != code
                    or row["date"] != pd.Timestamp(issue)
                    or row["model_short"] != model
                    or pd.to_numeric(row[config.period_in_month_col])
                    != data_reader._period_in_month_for_date(target, config.name)
                    or pd.to_numeric(row[config.period_col])
                    != data_reader._period_in_year_for_date(target, config.name)
                    or not _finite(row)
                ):
                    raise RuntimeError("Invalid exact product scope or values")

                fresh = _read(client, config, issue, code, model, issue, deadline)
                state = _exact_destination(fresh, model, expected, model in allowed_empty)
                if state == "healthy":
                    summary["healthy"].append(model)
                    continue
                if state == "protected":
                    summary["pending"][model] = "destination changed before write"
                    continue
                _check_deadline(deadline)
                if api_writer._write_combined_forecast_to_api(frame, config.name) is not True:
                    raise RuntimeError("Period API writer did not confirm success")
                persisted = _read(client, config, issue, code, model, issue, deadline)
                if _exact_destination(persisted, model, expected, False) != "healthy" or not all(
                    math.isclose(
                        float(persisted.iloc[0][key]), float(row[key]), rel_tol=1e-9, abs_tol=1e-9
                    )
                    for key in VALUES
                ):
                    raise RuntimeError("Exact period read-back failed")
                summary["written"].append(model)
            except Exception as error:
                summary["errors"][model] = str(error)

    if summary["errors"]:
        summary["status"] = "error"
    elif summary["pending"]:
        summary["status"] = "pending"
    return summary


def consume_pending_recoveries(
    config,
    forecast_date,
    *,
    codes=None,
    audit_dir=None,
    client=None,
    max_dates=3,
    budget_seconds=300,
    latest_only=False,
    excluded_issue_dates=(),
):
    """Consume at most three issue dates; failures leave their audit pending.

    Test mode and the shared recovery opt-out prevent any filesystem/API work.
    Non-boundary horizons are acknowledged as inapplicable, never shifted to a
    different issue date. Audits are bound to the current API destination hash.
    latest_only leaves superseded audits untouched for explicit manual recovery;
    each horizon independently selects its latest boundary at forecast_date.
    """
    result = {"completed": 0, "errors": []}
    if (
        os.getenv("SAPPHIRE_TEST_ENV", "").lower() == "true"
        or os.getenv("ML_FAILED_ISSUE_RECOVERY_ENABLED", "true").lower() == "false"
    ):
        return result
    if config.name not in ("pentad", "decad"):
        raise ValueError("Unsupported recovery horizon")
    directory = audit_dir or os.getenv("ML_FAILED_ISSUE_RECOVERY_AUDIT_DIR")
    if not directory:
        intermediate = os.getenv("ieasyforecast_intermediate_data_path")
        if not intermediate:
            return result
        directory = Path(intermediate) / "ml_failed_issue_recovery"
    directory = Path(directory).expanduser().resolve()
    if any((parent / ".git").exists() for parent in (directory, *directory.parents)):
        raise ValueError("Recovery audit directory must be outside a Git repository")
    horizon = "decade" if config.name == "decad" else "pentad"
    deadline = time.monotonic() + min(float(budget_seconds), 300)
    latest_issue = forecast_date
    if latest_only:
        boundary_check = (
            data_reader._is_pentad_boundary
            if config.name == "pentad"
            else data_reader._is_decad_boundary
        )
        while not boundary_check(latest_issue):
            latest_issue -= dt.timedelta(days=1)
        if latest_issue in excluded_issue_dates:
            return result
    pending = []
    date_last_attempt = {}
    unit_last_attempt = {}
    for path in directory.glob("*.json"):
        if len(path.stem) != 64:
            continue
        state = json.loads(path.read_text())
        if (
            state.get("status") == "verified"
            and state.get("period_rebuild_pending") is True
            and horizon in state.get("pending_horizons", [])
            and state.get("model") in MODELS
            and _identity(state) == path.stem
            and (codes is None or state["code"] in codes)
        ):
            issue = dt.date.fromisoformat(state["issue_date"])
            if issue <= forecast_date and (not latest_only or issue == latest_issue):
                pending.append((issue, state["code"], path))
                attempted = state.get("period_rebuild_attempted_at", {}).get(horizon, 0)
                date_last_attempt[issue] = min(date_last_attempt.get(issue, attempted), attempted)
                unit = (issue, state["code"])
                unit_last_attempt[unit] = min(unit_last_attempt.get(unit, attempted), attempted)
    # Never-attempted dates first, then least-recently-attempted dates. Attempt
    # timestamps live in each locked audit, so blocked old dates cannot starve
    # new repairs and a process restart does not reset the rotation.
    selected_dates = sorted(date_last_attempt, key=lambda d: (date_last_attempt[d], d))[
        : min(int(max_dates), 3)
    ]
    date_priority = {issue: rank for rank, issue in enumerate(selected_dates)}
    scheduled_units = sorted(
        (unit for unit in unit_last_attempt if unit[0] in date_priority),
        key=lambda unit: (date_priority[unit[0]], unit_last_attempt[unit], unit[1]),
    )
    for issue, code in scheduled_units:
        if time.monotonic() >= deadline:
            break
        try:
            with contextlib.ExitStack() as stack:
                states = []
                for d, c, path in sorted(pending):
                    if (d, c) != (issue, code):
                        continue
                    lock = stack.enter_context(open(path.with_suffix(".lock"), "a"))
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    state = json.loads(path.read_text())
                    if (
                        state.get("status") == "verified"
                        and state.get("period_rebuild_pending")
                        and horizon in state.get("pending_horizons", [])
                        and _identity(state) == path.stem
                    ):
                        states.append((path, state))
                if not states:
                    continue
                for path, state in states:
                    state.setdefault("period_rebuild_attempted_at", {})[horizon] = time.time()
                    _save_state(path, state)
                boundary = (
                    data_reader._is_pentad_boundary(issue)
                    if config.name == "pentad"
                    else data_reader._is_decad_boundary(issue)
                )
                if boundary:
                    if client is None:
                        client = api_writer._get_postprocessing_client()
                    _repair(
                        config,
                        issue,
                        code,
                        {s["model"] for _, s in states},
                        forecast_date,
                        client,
                        deadline,
                    )
                for path, state in states:
                    _ack(
                        path,
                        state,
                        horizon,
                        "verified" if boundary else "not_applicable_non_boundary",
                    )
                    result["completed"] += 1
        except Exception as error:
            result["errors"].append(
                f"{issue.isoformat()} {config.name}: {type(error).__name__}: {error}"
            )
    return result
