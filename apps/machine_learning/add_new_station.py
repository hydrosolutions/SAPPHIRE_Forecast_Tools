# --------------------------------------------------------------------
# LOAD LIBRARIES
# --------------------------------------------------------------------
# USAGE: SAPPHIRE_OPDEV_ENV=True SAPPHIRE_MODEL_TO_USE=TIDE python add_new_station.py
import logging
import os
import subprocess
import sys
from logging.handlers import TimedRotatingFileHandler

import pandas as pd

formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
# Ensure the logs directory exists
logs_dir = "logs"
if not os.path.exists(logs_dir):
    os.makedirs(logs_dir)
file_handler = TimedRotatingFileHandler("logs/log", when="midnight", interval=1, backupCount=30)
file_handler.setFormatter(formatter)
console_handler = logging.StreamHandler()
console_handler.setFormatter(formatter)
logger = logging.getLogger("make_ml_hindcast")
logger.setLevel(logging.DEBUG)
logger.handlers = []
logger.addHandler(file_handler)

import warnings

warnings.filterwarnings("ignore")


# Local libraries, installed with pip install -e ./iEasyHydroForecast
# Get the absolute path of the directory containing the current script
script_dir = os.path.dirname(os.path.abspath(__file__))

# Construct the path to the iEasyHydroForecast directory
forecast_dir = os.path.join(script_dir, "..", "iEasyHydroForecast")

# Add the forecast directory to the Python path
sys.path.append(forecast_dir)

# Import the setup_library module from the iEasyHydroForecast package
import setup_library as sl
from forecast_write_lease import maintenance_excluded_issue_dates
from scr import utils_ml_forecast
from scr.utils_ml_forecast import (
    _CANONICAL_GENERATION_MODELS,
    SAPPHIRE_API_AVAILABLE,
    _read_ml_forecasts_from_api,
    _write_ml_forecast_to_api,
    canonical_ml_mode,
    exclude_maintenance_forecast_rows,
    get_permitted_station_codes,
    preserve_excluded_forecast_csv_rows,
)


def call_hindcast_script(
    start_date: str,
    end_date: str,
    codes_hindcast: list,
    MODEL_TO_USE: str,
    intermediate_data_path: str,
    PREDICTION_MODE: str,
) -> pd.DataFrame:
    # --------------------------------------------------------------------
    # CALL THE HINDCAST SCRIPT
    # --------------------------------------------------------------------
    sys.path.append(os.path.dirname(os.path.abspath(__file__)))
    # Ensure the environment variable is set
    env = os.environ.copy()
    env["SAPPHIRE_MODEL_TO_USE"] = MODEL_TO_USE
    env["ieasyhydroforecast_START_DATE"] = start_date
    env["ieasyhydroforecast_END_DATE"] = end_date
    env["SAPPHIRE_HINDCAST_MODE"] = PREDICTION_MODE
    # transform the list to a string
    codes_hindcast = ",".join([str(code) for code in codes_hindcast])
    env["ieasyhydroforecast_NEW_STATIONS"] = codes_hindcast

    # Prepare the command
    command = [sys.executable, "hindcast_ML_models.py"]
    logger.info("Running hindcast command: %s", command)

    # Call the script with timeout guard
    _timeout_raw = os.getenv("SAPPHIRE_HINDCAST_TIMEOUT_SECONDS", "").strip()
    hindcast_timeout = int(_timeout_raw) if _timeout_raw else 14400
    logger.info("Hindcast timeout: %d seconds", hindcast_timeout)
    env["PYTHONUNBUFFERED"] = "1"
    try:
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            env=env,
            timeout=hindcast_timeout,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(
            f"Hindcast subprocess timed out after {hindcast_timeout}s "
            f"for {MODEL_TO_USE} {PREDICTION_MODE}"
        ) from exc
    if result.stdout:
        for line in result.stdout.splitlines():
            logger.info("[hindcast] %s", line)
    if result.stderr:
        for line in result.stderr.splitlines():
            logger.warning("[hindcast stderr] %s", line)

    # Check if the script ran successfully
    if result.returncode == 0:
        print("Hindcast ran successfully!")
        print()
    else:
        print("Hindcast failed with return code", result.returncode)
        print("Error output:")
        print(result.stderr)
        print()
        raise RuntimeError(
            f"Hindcast subprocess failed with return code "
            f"{result.returncode} for {MODEL_TO_USE} {PREDICTION_MODE}"
        )

    # --------------------------------------------------------------------
    # GET THE HINDCAST
    # --------------------------------------------------------------------
    # Path to the output directory
    OUTPUT_PATH_DISCHARGE = os.getenv("ieasyhydroforecast_OUTPUT_PATH_DISCHARGE")

    PATH_FORECAST = os.path.join(intermediate_data_path, OUTPUT_PATH_DISCHARGE)
    PATH_HINDCAST = os.path.join(PATH_FORECAST, "hindcast", MODEL_TO_USE)

    file_name = f"{MODEL_TO_USE}_{canonical_ml_mode(MODEL_TO_USE, PREDICTION_MODE)}_hindcast_daily_{start_date}_{end_date}.csv"

    hindcast = pd.read_csv(os.path.join(PATH_HINDCAST, file_name))

    return hindcast


def main():
    logger.info("--------------------------------------------------------------------")
    logger.info("Starting the script to add new stations to the forecast")
    print("--------------------------------------------------------------------")
    print("Starting the script to add new stations to the forecast")

    # --------------------------------------------------------------------
    # INITIALIZE THE ENVIRONMENT
    # --------------------------------------------------------------------

    # Load the environment variables
    sl.load_environment()
    excluded_issues = maintenance_excluded_issue_dates()
    # --------------------------------------------------------------------
    # DEFINE WHICH MODEL TO USE
    # --------------------------------------------------------------------
    MODEL_TO_USE = os.getenv("SAPPHIRE_MODEL_TO_USE")
    logger.info("Model to use: %s", MODEL_TO_USE)

    if MODEL_TO_USE not in ["TFT", "TIDE", "TSMIXER", "ARIMA"]:
        raise ValueError("Model not supported")
    else:
        print("Model to use: ", MODEL_TO_USE)

    # Access the environment variables
    intermediate_data_path = os.getenv("ieasyforecast_intermediate_data_path")
    OUTPUT_PATH_DISCHARGE = os.getenv("ieasyhydroforecast_OUTPUT_PATH_DISCHARGE")
    OUTPUT_PATH_DISCHARGE = os.path.join(intermediate_data_path, OUTPUT_PATH_DISCHARGE)
    # Extend the OUTPUT_PATH_DISCHARGE with the model name,
    OUTPUT_PATH_DISCHARGE = os.path.join(OUTPUT_PATH_DISCHARGE, MODEL_TO_USE)

    PATH_ERA5_REANALYSIS = os.getenv("ieasyhydroforecast_OUTPUT_PATH_REANALYSIS")
    PATH_ERA5_REANALYSIS = os.path.join(intermediate_data_path, PATH_ERA5_REANALYSIS)

    # Check if the directory exists and there is a file in it
    if not os.path.exists(PATH_ERA5_REANALYSIS):
        raise ValueError("The directory does not exist: ", PATH_ERA5_REANALYSIS)

    if not os.listdir(PATH_ERA5_REANALYSIS):
        raise ValueError("No forcing data. Please run the script: get_era5_reanalysis_data.py")

    # --------------------------------------------------------------------
    # Read in the decad and pentad forecast files (API-primary, CSV fallback)
    # Per-code reads — no date filter so stale stations are still found
    # (prevents daily re-triggering of hindcasts for inactive stations).
    # Invariant: rivers_to_predict (below) is always a subset of
    # permitted_codes because rivers_to_predict = (pentad_selection UNION
    # decad_selection) INTERSECT ml_available, and permitted_codes =
    # pentad_selection UNION decad_selection.
    # --------------------------------------------------------------------
    permitted_codes = get_permitted_station_codes()

    def _read_scoped(horizon_type: str) -> pd.DataFrame:
        """Read ML forecasts per-code to avoid full-table scan timeouts."""
        if permitted_codes is not None and len(permitted_codes) > 0:
            frames = []
            for code in sorted(permitted_codes):
                df = _read_ml_forecasts_from_api(
                    model_type=MODEL_TO_USE,
                    horizon_type=horizon_type,
                    code=code,
                )
                if not df.empty:
                    frames.append(df)
            return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        else:
            logger.warning(
                "add_new_station: org config unavailable — falling back to "
                "all-codes read with extended timeout"
            )
            return _read_ml_forecasts_from_api(
                model_type=MODEL_TO_USE,
                horizon_type=horizon_type,
                timeout=120,
            )

    decad_api = _read_scoped("decade")
    pentad_api = _read_scoped("pentad")

    if not decad_api.empty and not pentad_api.empty:
        decad_forecast = decad_api
        pentad_forecast = pentad_api
        logger.info("add_new_station: Using API data for date range")
    else:
        logger.warning(
            "add_new_station: API returned no forecasts for %s — "
            "falling back to CSV for date range",
            MODEL_TO_USE,
        )
        # CSV fallback (original logic)
        file_name = f"decad_{MODEL_TO_USE}_forecast.csv"
        decad_forecast = pd.read_csv(
            os.path.join(OUTPUT_PATH_DISCHARGE, file_name), parse_dates=["date"]
        )
        decad_forecast["forecast_date"] = pd.to_datetime(decad_forecast["forecast_date"])

        file_name = f"pentad_{MODEL_TO_USE}_forecast.csv"
        pentad_forecast = pd.read_csv(
            os.path.join(OUTPUT_PATH_DISCHARGE, file_name), parse_dates=["date"]
        )
        pentad_forecast["forecast_date"] = pd.to_datetime(pentad_forecast["forecast_date"])

    # --------------------------------------------------------------------
    # Define the start and end date
    # --------------------------------------------------------------------
    start_date = min(
        min(decad_forecast["forecast_date"]), min(pentad_forecast["forecast_date"])
    ).strftime("%Y-%m-%d")
    end_date = max(
        max(decad_forecast["forecast_date"]), max(pentad_forecast["forecast_date"])
    ).strftime("%Y-%m-%d")

    logger.info("Start date: %s", start_date)
    logger.info("End date: %s", end_date)
    # --------------------------------------------------------------------
    # Check which new codes are available
    # --------------------------------------------------------------------
    rivers_to_predict_pentad, rivers_to_predict_decad, hydroposts_available_for_ml_forecasting = (
        utils_ml_forecast.get_hydroposts_for_pentadal_and_decadal_forecasts()
    )
    # Combine rivers_to_predict_pentad and rivers_to_predict_decad to get all rivers to predict, only keep unique values
    rivers_to_predict = list(set(rivers_to_predict_pentad + rivers_to_predict_decad))
    # select only codes which the model can predict.
    mask_predictable = hydroposts_available_for_ml_forecasting[MODEL_TO_USE]
    codes_model_can_predict = hydroposts_available_for_ml_forecasting[mask_predictable][
        "code"
    ].tolist()
    rivers_to_predict = list(set(rivers_to_predict) & set(codes_model_can_predict))
    rivers_to_predict = [str(code) for code in rivers_to_predict]

    # --------------------------------------------------------------------
    # Compare which codes are new
    # --------------------------------------------------------------------
    # Get the codes that are already in the decad forecast
    codes_decad_forecast = [str(c) for c in decad_forecast["code"].unique()]
    pentad_codes = [str(c) for c in pentad_forecast["code"].unique()]

    # Get the codes that are new
    new_codes_decad = list(set(rivers_to_predict) - set(codes_decad_forecast))
    new_codes_pentad = list(set(rivers_to_predict) - set(pentad_codes))

    logger.info("New codes for decad forecast: %s", new_codes_decad)
    logger.info("New codes for pentad forecast: %s", new_codes_pentad)

    # --------------------------------------------------------------------
    # Call the hindcast script
    # --------------------------------------------------------------------
    # For canonical models (TFT/TiDE/TSMixer): one DECAD hindcast for the
    # union of all genuinely missing codes, then distribute per horizon.
    # ARIMA uses the original per-horizon pair of calls.
    _is_canonical = MODEL_TO_USE.upper() in _CANONICAL_GENERATION_MODELS
    if _is_canonical and (len(new_codes_pentad) > 0 or len(new_codes_decad) > 0):
        new_codes_union = sorted(set(new_codes_pentad) | set(new_codes_decad))
        logger.info(
            "Canonical model %s: single DECAD hindcast for union %s",
            MODEL_TO_USE,
            new_codes_union,
        )
        _union_hindcast = call_hindcast_script(
            start_date, end_date, new_codes_union, MODEL_TO_USE, intermediate_data_path, "DECAD"
        )
        _union_hindcast["forecast_date"] = pd.to_datetime(_union_hindcast["forecast_date"])
        _union_hindcast["date"] = pd.to_datetime(_union_hindcast["date"])
    else:
        _union_hindcast = None

    # Pentad
    if len(new_codes_pentad) > 0:
        if _is_canonical:
            logger.info("Pentad hindcast: filtering union for codes %s", new_codes_pentad)
            pentad_hindcast_daily = _union_hindcast[
                _union_hindcast["code"].astype(str).isin([str(c) for c in new_codes_pentad])
            ].copy()
        else:
            logger.info("Starting Hindcast Pentad in daily intervall")
            pentad_hindcast_daily = call_hindcast_script(
                start_date,
                end_date,
                new_codes_pentad,
                MODEL_TO_USE,
                intermediate_data_path,
                "PENTAD",
            )
            pentad_hindcast_daily["forecast_date"] = pd.to_datetime(
                pentad_hindcast_daily["forecast_date"]
            )
            pentad_hindcast_daily["date"] = pd.to_datetime(pentad_hindcast_daily["date"])
        pentad_hindcast_daily = exclude_maintenance_forecast_rows(
            pentad_hindcast_daily, excluded_issues
        )

    if new_codes_pentad and (not excluded_issues or not pentad_hindcast_daily.empty):
        logger.info("Pentad hindcast daily is generated")
        # Append the new pentad forecast to the existing pentad forecast
        pentad_forecast = pd.concat([pentad_forecast, pentad_hindcast_daily], ignore_index=True)
        # Sort by forecast_date and date
        pentad_forecast = pentad_forecast.sort_values(by=["forecast_date", "date"])
        # remove duplicates by code, date and forecast_date
        pentad_forecast = pentad_forecast.drop_duplicates(subset=["code", "date", "forecast_date"])

        # Save
        path_pentad_out_daily = os.path.join(
            OUTPUT_PATH_DISCHARGE, f"pentad_{MODEL_TO_USE}_forecast.csv"
        )
        pentad_forecast = preserve_excluded_forecast_csv_rows(
            pentad_forecast, path_pentad_out_daily, excluded_issues
        )
        pentad_forecast.to_csv(path_pentad_out_daily, index=False)
        # API write (primary) — CSV above is deprecated fallback
        if SAPPHIRE_API_AVAILABLE:
            try:
                ok = _write_ml_forecast_to_api(pentad_hindcast_daily, "pentad", MODEL_TO_USE)
                if ok:
                    logger.info("Wrote %d pentad hindcast rows to API", len(pentad_hindcast_daily))
                else:
                    logger.warning("API write returned failure for pentad %s", MODEL_TO_USE)
            except Exception as e:
                logger.error("Failed to write pentad hindcast to API: %s", e)
        print(
            f"The forecast files for model pentadal {MODEL_TO_USE} are saved in the directory: {OUTPUT_PATH_DISCHARGE}"
        )
    elif not new_codes_pentad:
        logger.info("No new codes for pentad forecast")

    # Decad
    if len(new_codes_decad) > 0:
        if _is_canonical:
            logger.info("Decad hindcast: filtering union for codes %s", new_codes_decad)
            decad_hindcast_daily = _union_hindcast[
                _union_hindcast["code"].astype(str).isin([str(c) for c in new_codes_decad])
            ].copy()
        else:
            logger.info("Starting Hindcast Decad in daily intervall")
            decad_hindcast_daily = call_hindcast_script(
                start_date, end_date, new_codes_decad, MODEL_TO_USE, intermediate_data_path, "DECAD"
            )
            decad_hindcast_daily["forecast_date"] = pd.to_datetime(
                decad_hindcast_daily["forecast_date"]
            )
            decad_hindcast_daily["date"] = pd.to_datetime(decad_hindcast_daily["date"])
        decad_hindcast_daily = exclude_maintenance_forecast_rows(
            decad_hindcast_daily, excluded_issues
        )

    if new_codes_decad and (not excluded_issues or not decad_hindcast_daily.empty):
        logger.info("Decad hindcast daily is generated")
        # Append the new decad forecast to the existing decad forecast
        decad_forecast = pd.concat([decad_forecast, decad_hindcast_daily], ignore_index=True)
        # Sort by forecast_date and date
        decad_forecast = decad_forecast.sort_values(by=["forecast_date", "date"])
        # remove duplicates by code, date and forecast_date
        decad_forecast = decad_forecast.drop_duplicates(subset=["code", "date", "forecast_date"])

        # Save
        path_decad_out_daily = os.path.join(
            OUTPUT_PATH_DISCHARGE, f"decad_{MODEL_TO_USE}_forecast.csv"
        )
        decad_forecast = preserve_excluded_forecast_csv_rows(
            decad_forecast, path_decad_out_daily, excluded_issues
        )
        decad_forecast.to_csv(path_decad_out_daily, index=False)
        # API write (primary) — CSV above is deprecated fallback
        if SAPPHIRE_API_AVAILABLE:
            try:
                ok = _write_ml_forecast_to_api(decad_hindcast_daily, "decade", MODEL_TO_USE)
                if ok:
                    logger.info("Wrote %d decad hindcast rows to API", len(decad_hindcast_daily))
                else:
                    logger.warning("API write returned failure for decad %s", MODEL_TO_USE)
            except Exception as e:
                logger.error("Failed to write decad hindcast to API: %s", e)
        print(
            f"The forecast files for model decadal {MODEL_TO_USE} are saved in the directory: {OUTPUT_PATH_DISCHARGE}"
        )
    elif not new_codes_decad:
        logger.info("No new codes for decad forecast")

    logger.info("The script to add new stations to the forecast is finished")
    print("The script to add new stations to the forecast is finished")
    print("--------------------------------------------------------------------")
    logger.info("--------------------------------------------------------------------")


if __name__ == "__main__":
    main()
