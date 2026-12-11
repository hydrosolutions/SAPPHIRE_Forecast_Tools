"""Exact-scope LT rebuilds from a fresh producer handoff, without LT model imports."""

import datetime as dt
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parents[2] / "iEasyHydroForecast"))

import pandas as pd
from long_term_recovery_io import (
    FORECAST_FIELDS,
    destination_hash,
    eligible,
    equivalent,
    healthy,
    identity,
    in_window,
    iso_date,
    key_tuple,
    number,
    preserve_metadata,
    read_exact,
    write_verified,
)
from src import data_reader, ensemble_calculator
from src.aggregation import derive_quarterly_from_monthly_same_issue, get_season_year
from src.model_names import (
    QUARTER_NATIVE_RAW_MODELS,
    QUARTERLY_DERIVED_MODELS,
    canonical_model_short,
)

ENSEMBLES = {"Naive Mean": "NAIVE_MEAN", "Skilled Mean": "SKILLED_MEAN"}


def _stored_skills(client, scope):
    pages = []
    for skip in range(0, 100000, 1000):
        page = client.read_skill_metrics(
            horizon=scope["horizon_type"], code=scope["code"], skip=skip, limit=1000
        )
        if page is None:
            raise ValueError("Missing skill API response")
        if not page.empty:
            if not (page["code"].astype(str) == scope["code"]).all():
                raise ValueError("Unexpected skill station")
            pages.append(page)
        if len(page) < 1000:
            break
    else:
        raise ValueError("Skill pagination limit exceeded")
    if not pages:
        return None
    frame = pd.concat(pages, ignore_index=True)
    if scope["horizon_type"] == "month":
        frame = data_reader._normalize_api_monthly_skill_metrics(frame)
    else:
        frame = data_reader._normalize_horizon_skill_metrics(frame, scope["horizon_type"])
    return data_reader._drop_tombstone_rows(frame)


def _skills(client, scope):
    frame = _stored_skills(client, scope)
    if frame is None:
        raise ValueError("No stored skills for recovered scope")
    return frame


def _normalized(rows, scope):
    frame = pd.DataFrame(rows).rename(columns={"model_type": "model_short"})
    frame["forecasted_discharge"] = [
        number(r.get("q")) if number(r.get("q")) is not None else number(r.get("q50")) for r in rows
    ]
    for field in FORECAST_FIELDS:
        if field not in frame:
            frame[field] = float("nan")
        else:
            # API null-only columns otherwise retain object dtype (None),
            # which cannot participate in the ensemble helper's weighted mean.
            frame[field] = pd.Series([number(value) for value in frame[field]], dtype=float)
    for field in ("date", "valid_from", "valid_to"):
        frame[field] = pd.to_datetime(frame[field])
    start = dt.date.fromisoformat(scope["valid_from"])
    frame["year"] = start.year
    frame["month"] = frame["month_in_year"] = start.month
    frame["quarter_in_year"] = (start.month - 1) // 3 + 1
    frame["season_year"] = start.year
    frame["season_in_year"] = 1
    if scope["horizon_type"] == "season":
        frame["season_year"] = get_season_year(start.year, start.month)
        frame["season_in_year"] = scope["horizon_value"]
    return frame


def _members(client, scope):
    sources = {key_tuple(key): identity(key) for key in scope["sources"]}
    if len(sources) != len(scope["sources"]):
        raise ValueError("Duplicate authorized source")
    trigger_keys = {key_tuple(key) for key in scope["triggers"]}
    if not trigger_keys or not trigger_keys.issubset(sources):
        raise ValueError("Missing authorized trigger")
    rows, active_triggers = [], set()
    for token, key in sources.items():
        if key["code"] != scope["code"] or key["date"] != scope["date"]:
            raise ValueError("Source escaped issue/station scope")
        is_month = scope["horizon_type"] == "quarter" and key["horizon_type"] == "month"
        if is_month:
            if not (
                scope["valid_from"] <= key["valid_from"] <= key["valid_to"] <= scope["valid_to"]
                and scope["horizon_value"] <= key["horizon_value"] <= scope["horizon_value"] + 2
            ):
                raise ValueError("Monthly source escaped quarter scope")
        elif any(
            key[field] != scope[field]
            for field in ("horizon_type", "horizon_value", "valid_from", "valid_to")
        ):
            raise ValueError("Source escaped forecast scope")
        row = read_exact(client, key)
        if token in trigger_keys and (not healthy(row) or row["flag"] != 1):
            raise ValueError("Recovery trigger is no longer healthy flag 1")
        if healthy(row) and (
            number(row.get("q")) is not None or number(row.get("q50")) is not None
        ):
            rows.append(row)
            if token in trigger_keys:
                active_triggers.add(token)
    frame, derived, contributors = _member_frames(rows, scope)
    return frame, derived, active_triggers & contributors


def _member_frames(rows, scope):
    if not rows:
        return pd.DataFrame(), pd.DataFrame(), set()
    direct = [r for r in rows if r["horizon_type"] == scope["horizon_type"]]
    derived = pd.DataFrame()
    contributors = {key_tuple(r) for r in direct}
    if scope["horizon_type"] == "season":
        direct = [
            r for r in direct if canonical_model_short(r["model_type"]) in QUARTER_NATIVE_RAW_MODELS
        ]
        contributors = {key_tuple(r) for r in direct}
    if scope["horizon_type"] == "quarter":
        direct = [
            r for r in direct if canonical_model_short(r["model_type"]) in QUARTER_NATIVE_RAW_MODELS
        ]
        contributors = {key_tuple(r) for r in direct}
        monthly = [r for r in rows if r["horizon_type"] == "month"]
        if monthly:
            renamed = pd.DataFrame(monthly).rename(columns={"model_type": "model_short"})
            derived, _ = derive_quarterly_from_monthly_same_issue(
                renamed,
                scope["horizon_value"],
                dt.date.fromisoformat(scope["date"]).day,
                QUARTERLY_DERIVED_MODELS | QUARTER_NATIVE_RAW_MODELS,
            )
            if not derived.empty:
                native = {canonical_model_short(r["model_type"]) for r in direct}
                derived = derived[
                    ~derived.model_short.map(canonical_model_short).isin(native)
                ].copy()
                derived_models = set(derived.model_short.map(canonical_model_short))
                contributors.update(
                    key_tuple(r)
                    for r in monthly
                    if canonical_model_short(r["model_type"]) in derived_models
                )
    frame = _normalized(direct, scope) if direct else pd.DataFrame()
    if not derived.empty:
        # Computation helper owns values; authorization owns the exact destination.
        derived["horizon_type"] = "quarter"
        derived["horizon_value"] = scope["horizon_value"]
        for field in ("date", "valid_from", "valid_to"):
            if not (pd.to_datetime(derived[field]) == pd.Timestamp(scope[field])).all():
                raise ValueError("Quarter derivation escaped authorized identity")
        frame = pd.concat([frame, derived], ignore_index=True)
    return frame, derived, contributors


def _payload(row, scope, model):
    for field in ("code", "date", "valid_from", "valid_to"):
        value = row.get(field)
        if value is not None and not pd.isna(value):
            normalized = str(value) if field == "code" else iso_date(value)
            if normalized != scope[field]:
                raise ValueError("Derived output escaped authorized identity")
    record = identity(dict(scope, model_type=model))
    record.update(flag=1, q=number(row.get("forecasted_discharge")))
    if record["q"] is None:
        raise ValueError("Derived output has no usable point forecast")
    for field in FORECAST_FIELDS:
        if field != "q":
            record[field] = number(row.get(field))
    composition = row.get("composition")
    if isinstance(composition, str):
        record["composition"] = composition
    return record


def _composition(value):
    return (
        {m.strip().upper().replace(" ", "_") for m in value.split(",") if m.strip()}
        if isinstance(value, str)
        else set()
    )


def consume_handoff(path, reference, client, *, skills_reader=None, excluded_issue_dates=()):
    reference = dt.date.fromisoformat(str(reference))
    excluded = {issue.isoformat() for issue in excluded_issue_dates}
    document = json.loads(Path(path).read_text())
    if (
        document.get("schema_version") != 1
        or document.get("destination_hash") != destination_hash()
        or document.get("forecast_date") != reference.isoformat()
        or not isinstance(document.get("scopes"), list)
    ):
        raise ValueError("Invalid or stale LT recovery handoff")
    summary = dict(written=0, unchanged=0, blocked=0, errors=[])
    seen = set()
    for scope in document["scopes"]:
        try:
            canonical = identity(dict(scope, model_type="NAIVE_MEAN"))
            if canonical["date"] in excluded:
                continue
            token = key_tuple(canonical)
            if token in seen:
                raise ValueError("Duplicate consumer scope")
            seen.add(token)
            if not in_window(scope["date"], reference):
                raise ValueError("Consumer issue outside recovery window")
            frame, derived, triggers = _members(client, scope)
            if not triggers:
                summary["blocked"] += 1
                continue
            skills = (skills_reader or _skills)(client, scope)
            if skills is None or skills.empty:
                raise ValueError("No applicable stored skills")
            function = {
                "month": ensemble_calculator.create_monthly_ensemble_forecasts,
                "quarter": ensemble_calculator.create_quarterly_ensemble_forecasts,
                "season": ensemble_calculator.create_seasonal_ensemble_forecasts,
            }[scope["horizon_type"]]
            joint = function(frame, skills)
            aggregate = joint[joint.model_short.isin(ENSEMBLES)].copy()
            outputs = [
                (row, ENSEMBLES[row["model_short"]], True) for row in aggregate.to_dict("records")
            ]
            outputs.extend((row, row["model_short"], False) for row in derived.to_dict("records"))
            trigger_models = {key[4].upper().replace(" ", "_") for key in triggers}
            output_keys = set()
            for row, model, is_ensemble in outputs:
                contributing_models = (
                    _composition(row.get("composition"))
                    if is_ensemble
                    else {canonical_model_short(model)}
                )
                if not trigger_models.intersection(contributing_models):
                    continue
                record = _payload(row, scope, model)
                key = key_tuple(record)
                if key in output_keys:
                    raise ValueError("Duplicate derived output")
                output_keys.add(key)
                existing = read_exact(client, record)
                if not is_ensemble and healthy(existing):
                    # Direct/native quarter and monthly-derived rows share a key.
                    # Never replace a healthy member merely because the reader
                    # intentionally selects monthly-derived values in memory.
                    summary["unchanged"] += 1
                    continue
                if is_ensemble and healthy(existing):
                    before, after = (
                        _composition(existing.get("composition")),
                        _composition(record.get("composition")),
                    )
                    if not before or not before.issubset(after):
                        raise ValueError("Existing ensemble membership would be lost")
                    if any(
                        number(existing.get(f)) is not None and number(record.get(f)) is None
                        for f in FORECAST_FIELDS
                    ):
                        raise ValueError("Existing ensemble forecast fields would be lost")
                elif not eligible(existing):
                    raise ValueError("Derived destination is not recoverable")
                record = preserve_metadata(record, existing)
                if equivalent(existing, record):
                    summary["unchanged"] += 1
                    continue
                write_verified(client, record)
                summary["written"] += 1
        except Exception as error:
            summary["errors"].append(f"{type(error).__name__}: {error}")
    return summary


@dataclass(frozen=True)
class ExactLongTermSkillRoster:
    """The configured station universe and complete skill context for one horizon."""

    horizon_type: str
    station_codes: frozenset[str]
    frame: pd.DataFrame


def read_exact_skill_roster(client, scope, *, station_codes):
    """Read the operational skill universe with strict per-station API reads."""
    horizon = scope["horizon_type"]
    if horizon not in ("month", "quarter", "season"):
        raise ValueError("Unsupported long-term skill horizon")
    codes = tuple(station_codes)
    if (
        isinstance(station_codes, str)
        or any(not isinstance(code, str) or not code or code.strip() != code for code in codes)
        or len(set(codes)) != len(codes)
        or scope["code"] not in codes
    ):
        raise ValueError("Expected a configured skill roster including the target station")
    frames = []
    for code in codes:
        frame = _stored_skills(client, dict(scope, code=code))
        if frame is not None and not frame.empty:
            frames.append(frame)
    frame = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    return ExactLongTermSkillRoster(horizon, frozenset(codes), frame)


def _exact_skill_frame(skill_snapshot, scope):
    if skill_snapshot is None:
        return pd.DataFrame()
    if not isinstance(skill_snapshot, ExactLongTermSkillRoster):
        if not skill_snapshot.empty and not skill_snapshot["code"].eq(scope["code"]).all():
            raise ValueError("Skills escaped the exact station scope")
        return skill_snapshot

    horizon = scope["horizon_type"]
    if skill_snapshot.horizon_type != horizon or scope["code"] not in skill_snapshot.station_codes:
        raise ValueError("Skill roster does not match the exact horizon and target station")
    frame = skill_snapshot.frame
    if frame.empty:
        return frame
    period_col = f"{horizon}_in_year"
    if not {"code", "model_short", period_col, "mae"}.issubset(frame.columns):
        raise ValueError("Skill roster is missing the requested horizon's period keys")
    if not frame["code"].isin(skill_snapshot.station_codes).all() or (
        "horizon_type" in frame and not frame["horizon_type"].isin([horizon]).all()
    ):
        raise ValueError("Skill rows escaped the configured station roster or horizon")
    periods = pd.to_numeric(frame[period_col], errors="coerce")
    minimum = 0 if horizon == "season" else 1
    maximum = {"month": 12, "quarter": 4, "season": None}[horizon]
    if (
        periods.isna().any()
        or not (periods.ge(minimum) & periods.mod(1).eq(0)).all()
        or (maximum is not None and not periods.le(maximum).all())
    ):
        raise ValueError("Skill roster contains invalid horizon periods")
    if "horizon_value" in frame:
        leads = pd.to_numeric(frame["horizon_value"].dropna(), errors="coerce")
        if not (leads.ge(0) & leads.mod(1).eq(0)).all():
            raise ValueError("Skill roster contains invalid leads")
    # The ordinary estimator computes its MAE epsilon before joining on the
    # target station, period and (where applicable) lead. Retain the entire
    # validated horizon roster and only pass the exact forecasts to that join.
    return frame


def _exact_product_plan(scope, planned_products, authorized_monthly_sources):
    """Validate every expanded source key before reading any forecast state."""
    if not planned_products:
        raise ValueError("An explicit long-term destination and source plan is required")
    allowed_monthly = {key_tuple(key) for key in authorized_monthly_sources}

    plan = {}
    for model, sources in planned_products.items():
        destination = identity(dict(scope, model_type=model))
        canonical_model = canonical_model_short(destination["model_type"])
        is_ensemble = canonical_model in ENSEMBLES.values()
        is_derived = scope["horizon_type"] == "quarter" and canonical_model in (
            QUARTER_NATIVE_RAW_MODELS | QUARTERLY_DERIVED_MODELS
        )
        if not is_ensemble and not is_derived:
            raise ValueError("Unsupported exact derived product")
        source_keys = {}
        monthly_models = {}
        direct_models = set()
        for source in sources:
            key = identity(source)
            token = key_tuple(key)
            member = canonical_model_short(key["model_type"])
            if not member or member in set(ENSEMBLES.values()) | {"ENSEMBLE_MEAN"}:
                raise ValueError("Only raw members may contribute to exact recovery")
            if token in source_keys:
                raise ValueError("Duplicate authorized source")
            if key["date"] != scope["date"] or key["code"] != scope["code"]:
                raise ValueError("Source escaped issue/station scope")
            horizon = scope["horizon_type"]
            if horizon == "quarter" and key["horizon_type"] == "month":
                if token not in allowed_monthly:
                    raise ValueError("Monthly source lacks separate quarter authorization")
                if member not in (QUARTER_NATIVE_RAW_MODELS | QUARTERLY_DERIVED_MODELS):
                    raise ValueError("Unsupported monthly-to-quarter model")
                lead_offset = key["horizon_value"] - scope["horizon_value"]
                start = pd.Timestamp(scope["valid_from"]) + pd.DateOffset(months=lead_offset)
                end = start + pd.offsets.MonthEnd(0)
                if (
                    lead_offset not in (0, 1, 2)
                    or start.day != 1
                    or start.date().isoformat() != key["valid_from"]
                    or end.date().isoformat() != key["valid_to"]
                    or end.date().isoformat() > scope["valid_to"]
                ):
                    raise ValueError("Monthly source escaped authorized quarter validity")
                monthly_models.setdefault(member, set()).add(lead_offset)
            else:
                if any(
                    key[field] != scope[field]
                    for field in ("horizon_type", "horizon_value", "valid_from", "valid_to")
                ):
                    raise ValueError("Source escaped exact forecast validity")
                if horizon in ("quarter", "season") and member not in QUARTER_NATIVE_RAW_MODELS:
                    raise ValueError("Unsupported native long-term source model")
                if member in direct_models:
                    raise ValueError("Duplicate normalized source model")
                direct_models.add(member)
            source_keys[token] = key
        members = direct_models | set(monthly_models)
        if (
            direct_models.intersection(monthly_models)
            or any(offsets != {0, 1, 2} for offsets in monthly_models.values())
            or (is_ensemble and len(members) < 2)
            or (not is_ensemble and (direct_models or members != {canonical_model}))
        ):
            raise ValueError("Invalid planned exact contributor composition")
        if destination["model_type"] in plan:
            raise ValueError("Duplicate exact derived product")
        plan[destination["model_type"]] = (destination, source_keys, members, is_ensemble)
    return plan


def plan_exact_scope_products(
    issue: dt.date,
    scope,
    raw_sources,
    client,
    *,
    authorized_monthly_sources=(),
    skill_roster: ExactLongTermSkillRoster,
    read_lock,
):
    """Derive exact LT destination membership from the complete planned raw roster.

    The caller identifies the native keys selected by the operational schedule,
    including expected keys still awaiting recovery. A missing expected native
    key blocks planning even if its monthly fallback is present. Supply only
    separately authorized complete same-issue monthly triplets for quarter.

    Return None while a required raw input is incomplete. An empty mapping
    means the verified roster and ordinary skill rules produced no products.
    Pass the returned mapping and same skill roster to repair_exact_scope.
    The function reads exact raw keys under read_lock and does not write.
    """
    scope = identity(dict(scope, model_type="NAIVE_MEAN"))
    scope.pop("model_type")
    if type(issue) is not dt.date or issue.isoformat() != scope["date"]:
        raise ValueError("Exact destination must match the explicitly requested issue")
    if not isinstance(skill_roster, ExactLongTermSkillRoster):
        raise ValueError("Exact product planning requires the configured skill roster")
    skills = _exact_skill_frame(skill_roster, scope)
    horizon = scope["horizon_type"]
    allowed = QUARTER_NATIVE_RAW_MODELS
    if horizon == "month":
        allowed |= QUARTERLY_DERIVED_MODELS

    native = {}
    for source in raw_sources:
        key = identity(source)
        model = canonical_model_short(key["model_type"])
        if model not in allowed or model in native:
            raise ValueError("Unsupported or duplicate exact native source model")
        if any(key[field] != value for field, value in scope.items()):
            raise ValueError("Native source escaped exact forecast scope")
        native[model] = (key,)

    monthly = {}
    monthly_keys = tuple(identity(source) for source in authorized_monthly_sources)
    for key in monthly_keys:
        monthly.setdefault(canonical_model_short(key["model_type"]), []).append(key)
    if monthly:
        start = pd.Timestamp(issue).replace(day=1) + pd.DateOffset(months=scope["horizon_value"])
        end = start + pd.DateOffset(months=3) - pd.Timedelta(days=1)
        if (
            horizon != "quarter"
            or start.month not in (1, 4, 7, 10)
            or start.date().isoformat() != scope["valid_from"]
            or end.date().isoformat() != scope["valid_to"]
        ):
            raise ValueError("Monthly triplets require a matching operational quarter")
        _exact_product_plan(scope, monthly, monthly_keys)
        if any(
            len(keys) != 3 or any(key["horizon_type"] != "month" for key in keys)
            for keys in monthly.values()
        ):
            raise ValueError("Expected complete authorized monthly triplets")

    members = {model: tuple(keys) for model, keys in monthly.items()} | native
    if not members:
        return {}
    required = {key_tuple(key): key for group in members.values() for key in group}
    rows = []
    with read_lock:
        for key in required.values():
            row = read_exact(client, key)
            if (
                not healthy(row)
                or row["flag"] not in (0, 1)
                or (number(row.get("q")) is None and number(row.get("q50")) is None)
            ):
                return None
            rows.append(row)

    frame, derived, contributors = _member_frames(rows, scope)
    if contributors != required.keys():
        raise ValueError("Verified raw keys do not form the planned forecast membership")
    if skills.empty:
        return {}
    function = {
        "month": ensemble_calculator.create_monthly_ensemble_forecasts,
        "quarter": ensemble_calculator.create_quarterly_ensemble_forecasts,
        "season": ensemble_calculator.create_seasonal_ensemble_forecasts,
    }[horizon]
    joint = function(frame, skills.copy())
    planned = {
        model: members[canonical_model_short(model)] for model in derived.get("model_short", ())
    }
    ensembles = joint.loc[joint["model_short"].isin(ENSEMBLES)]
    for _, row in ensembles.iterrows():
        model = row["model_short"]
        selected = _composition(row.get("composition"))
        if model in planned or not selected <= members.keys():
            raise ValueError("Invalid exact ensemble membership")
        if any(pd.isna(row.get(field)) for field in ("code", "date", "valid_from", "valid_to")):
            raise ValueError("Planned ensemble is missing exact identity fields")
        _payload(row, scope, model)
        planned[model] = tuple(key for member in sorted(selected) for key in members[member])
    if planned:
        _exact_product_plan(scope, planned, monthly_keys)
    return planned


def _exact_destination(existing, ensemble, members, allow_empty):
    if existing is None:
        return "writable"
    composition = _composition(existing.get("composition"))
    if healthy(existing):
        point = number(existing.get("q")) is not None or number(existing.get("q50")) is not None
        if point and (not ensemble or composition == members):
            return "healthy"
        return "protected"
    if (
        allow_empty
        and eligible(existing)
        and (not ensemble or not composition or composition == members)
    ):
        return "writable"
    return "protected"


def _exact_computed_output(frame, derived, scope, product, members, is_ensemble, skills):
    if is_ensemble:
        function = {
            "month": ensemble_calculator.create_monthly_ensemble_forecasts,
            "quarter": ensemble_calculator.create_quarterly_ensemble_forecasts,
            "season": ensemble_calculator.create_seasonal_ensemble_forecasts,
        }[scope["horizon_type"]]
        candidates = function(frame, skills)
    else:
        candidates = derived
    if candidates.empty:
        return None
    matches = candidates[
        candidates["model_short"].map(canonical_model_short).eq(canonical_model_short(product))
    ]
    if matches.empty:
        return None
    if len(matches) != 1:
        raise ValueError("Duplicate exact derived output")
    row = matches.iloc[0]
    if is_ensemble and _composition(row.get("composition")) != members:
        return None
    if any(pd.isna(row.get(field)) for field in ("code", "date", "valid_from", "valid_to")):
        raise ValueError("Derived output is missing exact identity fields")
    return _payload(row, scope, product)


def repair_exact_scope(
    issue: dt.date,
    scope,
    planned_products,
    client,
    *,
    write_lock,
    authorized_monthly_sources=(),
    approved_empty_models=(),
    skills_reader=None,
):
    """Repair exact LT products from the caller's full planned contributor scope.

    Deployment and calendar eligibility belong to the caller's issued plan.
    Scope gives one issue/station/horizon/validity tuple. Each destination in
    planned_products names all its required raw identities, including ones
    still pending. Monthly-to-quarter inputs additionally require individual
    authorization. The caller supplies the shared forecast-writer lock that
    covers all source/destination reads and verified writes in this function.
    A skills_reader may supply ExactLongTermSkillRoster to match operational
    weighting over the full configured station set.
    """
    scope = identity(dict(scope, model_type="NAIVE_MEAN"))
    scope.pop("model_type")
    if type(issue) is not dt.date or issue.isoformat() != scope["date"]:
        raise ValueError("Exact destination must match the explicitly requested issue")
    plan = _exact_product_plan(scope, planned_products, authorized_monthly_sources)
    allowed_empty = {
        identity(dict(scope, model_type=model))["model_type"] for model in approved_empty_models
    }
    if not allowed_empty.issubset(plan):
        raise ValueError("Approved empty models must belong to the exact plan")

    summary = {"status": "complete", "written": [], "healthy": [], "pending": {}, "errors": {}}
    if (
        os.getenv("SAPPHIRE_TEST_ENV", "").lower() == "true"
        or os.getenv("LT_FAILED_ISSUE_RECOVERY_ENABLED", "true").lower() == "false"
    ):
        return {**summary, "status": "disabled"}
    if os.getenv("SAPPHIRE_API_ENABLED", "true").lower() != "true" or client is None:
        return {**summary, "status": "error", "errors": {"api": "Exact recovery requires API"}}

    source_cache = {}
    skill_frame = None
    with write_lock:
        for model, (destination, sources, members, is_ensemble) in plan.items():
            try:
                existing = read_exact(client, destination)
                state = _exact_destination(existing, is_ensemble, members, model in allowed_empty)
                if state == "healthy":
                    summary["healthy"].append(model)
                    continue
                if state == "protected":
                    summary["pending"][model] = "existing record cannot be safely replaced"
                    continue
                rows = []
                for token, key in sources.items():
                    if token not in source_cache:
                        source_cache[token] = read_exact(client, key)
                    row = source_cache[token]
                    if (
                        healthy(row)
                        and row["flag"] in (0, 1)
                        and (number(row.get("q")) is not None or number(row.get("q50")) is not None)
                    ):
                        rows.append(row)
                if len(rows) != len(sources):
                    summary["pending"][model] = "incomplete planned raw inputs"
                    continue
                frame, derived, contributors = _member_frames(rows, scope)
                if contributors != set(sources):
                    summary["pending"][model] = "incomplete planned derived inputs"
                    continue
                if is_ensemble:
                    if skill_frame is None:
                        read_skills = skills_reader or _stored_skills
                        skill_frame = _exact_skill_frame(read_skills(client, scope), scope)
                    if skill_frame.empty:
                        summary["pending"][model] = "required stored skills are missing"
                        continue
                record = _exact_computed_output(
                    frame,
                    derived,
                    scope,
                    model,
                    members,
                    is_ensemble,
                    skill_frame.copy() if skill_frame is not None else None,
                )
                if record is None:
                    summary["pending"][model] = "planned product or required skill unavailable"
                    continue
                if identity(record) != destination:
                    raise ValueError("Derived product escaped planned destination")
                fresh = read_exact(client, destination)
                state = _exact_destination(fresh, is_ensemble, members, model in allowed_empty)
                if state == "healthy":
                    summary["healthy"].append(model)
                    continue
                if state == "protected":
                    summary["pending"][model] = "destination changed before write"
                    continue
                write_verified(client, preserve_metadata(record, fresh))
                summary["written"].append(model)
            except Exception as error:
                summary["errors"][model] = str(error)

    if summary["errors"]:
        summary["status"] = "error"
    elif summary["pending"]:
        summary["status"] = "pending"
    return summary
