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

import pandas as pd

# Add parent directory for iEasyHydroForecast imports
script_dir = os.path.dirname(os.path.abspath(__file__))
forecast_dir = os.path.join(script_dir, "..", "iEasyHydroForecast")
sys.path.insert(0, forecast_dir)
sys.path.insert(0, script_dir)

import setup_library as sl
from config_forecast import ForecastConfig
from lt_schedule_rules import ISSUE_DAY_TOLERANCE, within_issue_window
from lt_utils import model_scheduled_issue_date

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
    args = parser.parse_args()

    if args.today:
        today = pd.Timestamp(args.today)
    else:
        today = pd.Timestamp.now().normalize()

    logger.info("Checking schedule for %s", today.date())

    result = query_schedule(today)

    logger.info("Active modes: %s", result["active_modes"])
    for mode, reason in result["skipped_modes"].items():
        logger.info("Skipped %s: %s", mode, reason)
    logger.info("Skill metric types: %s", result["skill_metric_types"])

    # Clean JSON to stdout for shell parsing
    print(json.dumps(result))


if __name__ == "__main__":
    main()
