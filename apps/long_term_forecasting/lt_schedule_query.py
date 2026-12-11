"""Query which long-term forecast modes are active for a given date.

Reads all mode JSON configs and reports which modes should run today,
based on operational_issue_day and per-model forecast_months restrictions.

Usage:
    ieasyhydroforecast_env_file_path=... python lt_schedule_query.py [--today YYYY-MM-DD]

Outputs JSON to stdout:
    {
      "active_modes": ["month_0"],
      "skipped_modes": {"month_1": "13 days from issue date 2026-03-25", ...},
      "skill_metric_types": ["MONTHLY"]
    }

All logging goes to stderr so stdout is clean JSON for shell parsing.
"""

import argparse
import json
import logging
import os
import sys
from contextlib import redirect_stdout
from datetime import date

import pandas as pd

# Add parent directory for iEasyHydroForecast imports
script_dir = os.path.dirname(os.path.abspath(__file__))
forecast_dir = os.path.join(script_dir, "..", "iEasyHydroForecast")
sys.path.insert(0, forecast_dir)
sys.path.insert(0, script_dir)

import setup_library as sl
from config_forecast import ForecastConfig
from lt_recovery import member_model_names
from lt_schedule_rules import ISSUE_DAY_TOLERANCE, within_issue_window
from lt_utils import effective_operational_issue_date, model_scheduled_issue_date

# Log to stderr only
logger = logging.getLogger("lt_schedule_query")
handler = logging.StreamHandler(sys.stderr)
handler.setFormatter(logging.Formatter("%(levelname)s: %(message)s"))
logger.addHandler(handler)
logger.setLevel(logging.INFO)

HORIZON_TYPE_TO_SKILL = {
    "month": "MONTHLY",
    "quarter": "QUARTERLY",
    "season": "SEASONAL",
}

# Modes used only for calibration / retraining, not operational scheduling.
# Keep them in ieasyhydroforecast_ml_long_term_supported_modes so the
# maintenance pipeline can reference them, but skip in query_schedule().
NON_OPERATIONAL_MODES = {"monthly"}


class _ReadOnlyScheduleConfig(ForecastConfig):
    def synchronize_forecast_settings(self):
        """Schedule lookup uses the mode and model files without updating them."""


def query_due_members(
    today: date, *, config: _ReadOnlyScheduleConfig | None = None
) -> dict[str, dict[str, date]]:
    """Find every scheduled raw member and its persisted issue date.

    The caller supplies the deployment's local calendar date and may supply a
    read-only configuration. Loading failures propagate so callers cannot
    mistake unreadable settings for an empty scope.
    """
    reference = pd.Timestamp(today)
    settings = _ReadOnlyScheduleConfig() if config is None else config
    result = {}
    for mode in settings.LT_supported_modes:
        if mode in NON_OPERATIONAL_MODES:
            continue
        settings.load_forecast_config(forecast_mode=mode)
        due = {}
        for model in member_model_names(settings):
            try:
                scheduled = model_scheduled_issue_date(settings, model, reference)
            except ValueError as error:
                raise ValueError(f"Invalid schedule for {mode}/{model}: {error}") from error
            issue = effective_operational_issue_date(reference, scheduled)
            if issue is not None:
                due[model] = issue.date()
        if due:
            result[mode] = due
    return result


def query_scheduled_replay_keys(today: date) -> list[dict[str, str | int]]:
    """List exact raw keys a scheduled job can bind to its own execution record."""
    from long_term_recovery_io import key_tuple
    from recover_latest_forecasts import _exact_cli_stations, _forecast_station_code, expected_key
    from run_forecast import _read_station_codes

    if type(today) is not date:
        raise ValueError("Scheduled LT replay requires a captured operating date")
    settings = _ReadOnlyScheduleConfig()
    due = query_due_members(today, config=settings)
    if not due:
        return []

    stations = _read_station_codes()
    if not stations or any(not code or code != code.strip() for code in stations):
        raise ValueError("Scheduled LT replay requires valid configured station codes")
    _exact_cli_stations(stations, set(stations))
    station_keys = [(code, _forecast_station_code(code)) for code in stations]

    result = []
    seen = set()
    for mode, members in due.items():
        settings.load_forecast_config(forecast_mode=mode)
        for member, issue in members.items():
            for input_code, code in station_keys:
                key = expected_key(settings, member, issue, code)
                token = key_tuple(key)
                if token in seen:
                    raise ValueError("Scheduled LT replay contains duplicate raw API identities")
                seen.add(token)
                result.append({"mode": mode, "member": member, "input_code": input_code, **key})
    return result


def query_schedule(today: pd.Timestamp) -> dict:
    """Determine which long-term modes are active for the given date.

    Args:
        today: The date to check against mode configs.

    Returns:
        Dict with active_modes, skipped_modes, and skill_metric_types.
    """
    sl.load_environment()

    config = ForecastConfig()
    supported_modes = config.LT_supported_modes

    active_modes = []
    skipped_modes = {}
    skill_types = set()

    for mode in supported_modes:
        if mode in NON_OPERATIONAL_MODES:
            skipped_modes[mode] = "non-operational (calibration/retraining only)"
            continue

        try:
            config.load_forecast_config(forecast_mode=mode)
        except Exception as e:
            logger.warning("Failed to load config for mode %s: %s", mode, e)
            skipped_modes[mode] = f"config load error: {e}"
            continue

        for model_name in config.get_models_to_run():
            try:
                issue_date = model_scheduled_issue_date(config, model_name, today)
            except ValueError as exc:
                raise ValueError(f"Invalid schedule for {mode}/{model_name}: {exc}") from exc
            if within_issue_window((today - issue_date).days):
                break
        else:
            skipped_modes[mode] = f"no models within {ISSUE_DAY_TOLERANCE} days of their issue date"
            continue

        active_modes.append(mode)
        horizon_type = config.get_horizon_type()
        skill_type = HORIZON_TYPE_TO_SKILL.get(horizon_type)
        if skill_type:
            skill_types.add(skill_type)

    return {
        "active_modes": active_modes,
        "skipped_modes": skipped_modes,
        "skill_metric_types": sorted(skill_types),
    }


def main():
    parser = argparse.ArgumentParser(description="Query active long-term forecast modes for a date")
    parser.add_argument(
        "--today",
        type=str,
        default=None,
        help="Override date in YYYY-MM-DD format (default: today)",
    )
    query = parser.add_mutually_exclusive_group()
    query.add_argument(
        "--due-members",
        action="store_true",
        help="List individual due members and their stored issue dates without writing settings",
    )
    query.add_argument(
        "--replay-keys",
        action="store_true",
        help="List configured raw forecast keys for an explicitly captured operating date",
    )
    args = parser.parse_args()

    if args.replay_keys:
        try:
            reference = date.fromisoformat(args.today or "")
        except ValueError:
            parser.error("--replay-keys requires --today in YYYY-MM-DD format")
        if args.today != reference.isoformat():
            parser.error("--replay-keys requires --today in YYYY-MM-DD format")
        with redirect_stdout(sys.stderr):
            keys = query_scheduled_replay_keys(reference)
        print(json.dumps({"reference_date": reference.isoformat(), "replay_keys": keys}))
        return

    if args.today:
        today = pd.Timestamp(args.today)
    else:
        today = pd.Timestamp.now().normalize()

    logger.info("Checking schedule for %s", today.date())

    if args.due_members:
        members = query_due_members(today.date())
        print(
            json.dumps(
                {
                    "due_members": {
                        mode: {model: issue.isoformat() for model, issue in dates.items()}
                        for mode, dates in members.items()
                    }
                }
            )
        )
        return

    result = query_schedule(today)

    logger.info("Active modes: %s", result["active_modes"])
    for mode, reason in result["skipped_modes"].items():
        logger.info("Skipped %s: %s", mode, reason)
    logger.info("Skill metric types: %s", result["skill_metric_types"])

    # Clean JSON to stdout for shell parsing
    print(json.dumps(result))


if __name__ == "__main__":
    main()
