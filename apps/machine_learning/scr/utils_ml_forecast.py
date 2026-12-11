# --------------------------------------------------------------------
# UTILS FOR ML FORECAST
# --------------------------------------------------------------------
#        _
#      _( )_
#    _(     )_      /\
#   (_________)    /  \/\            /\
#     \  \  \     /      \_____/\   /  \
#       \  \     /                \/    \
#         \  \                           \
#
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
#    ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
#       ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# --------------------------------------------------------------------
# DESCRIPTION:
# This script contains utility functions for the machine learning forecast
# --------------------------------------------------------------------


# --------------------------------------------------------------------
# Load Libraries
# --------------------------------------------------------------------
import datetime
import json
import logging
import os

import numpy as np
import pandas as pd
import pytorch_lightning as pl
from pe_oudin.PE_Oudin import PE_Oudin
from pytorch_lightning.callbacks import Callback
from suntime import Sun

logging.getLogger("pytorch_lightning.utilities.rank_zero").setLevel(logging.WARNING)
logging.getLogger("pytorch_lightning.accelerators.cuda").setLevel(logging.WARNING)
logging.getLogger().setLevel(logging.WARNING)
import warnings

warnings.filterwarnings("ignore")
logging.basicConfig(level=logging.WARNING)
logger = logging.getLogger(__name__)

# --------------------------------------------------------------------
# SAPPHIRE API Client Imports
# --------------------------------------------------------------------
try:
    from sapphire_api_client import (
        SapphireAPIError,
        SapphirePostprocessingClient,
        SapphirePreprocessingClient,
    )

    SAPPHIRE_API_AVAILABLE = True
except ImportError:
    SAPPHIRE_API_AVAILABLE = False
    SapphirePostprocessingClient = None
    SapphirePreprocessingClient = None
    SapphireAPIError = Exception

# Import forecast_library for API data reading
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "iEasyHydroForecast"))
import forecast_library as fl
from forecast_day_imputation import final_forecast_day_updates


# --------------------------------------------------------------------
# CALLBACKS
# --------------------------------------------------------------------
class LossLogger(Callback):
    # This class is needed for the models initialization
    def __init__(self):
        self.train_loss = []
        self.val_loss = []

    # will automatically be called at the end of each epoch
    def on_train_epoch_end(self, trainer: "pl.Trainer", pl_module: "pl.LightningModule") -> None:
        self.train_loss.append(float(trainer.callback_metrics["train_loss"]))

    def on_validation_epoch_end(
        self, trainer: "pl.Trainer", pl_module: "pl.LightningModule"
    ) -> None:
        self.val_loss.append(float(trainer.callback_metrics["val_loss"]))


# --------------------------------------------------------------------
# Read meteo data combined (Temperature and Precipitation)
# --------------------------------------------------------------------
def _last_weather_day_rows(
    temperature: pd.DataFrame,
    precipitation: pd.DataFrame,
    forecast_dates: pd.DatetimeIndex,
) -> pd.DataFrame:
    """Build replacement rows only for an incomplete final forecast day."""
    first_day = forecast_dates.min()
    forecast_weather = temperature.loc[temperature["date"] >= first_day].merge(
        precipitation.loc[precipitation["date"] >= first_day],
        on=["code", "date"],
        how="outer",
    )
    weather_columns = ["T", "P"]
    return final_forecast_day_updates(
        forecast_weather,
        forecast_dates,
        value_columns=weather_columns,
        required_columns=weather_columns,
    )


def read_meteo_data_combined(
    site_codes: list = None,
    start_date: str = None,
    end_date: str = None,
    csv_path_t: str = None,
    csv_path_p: str = None,
    *,
    forecast_dates: pd.DatetimeIndex | None = None,
) -> pd.DataFrame:
    """
    Read both temperature and precipitation meteo data and merge them.

    This helper function:
    - Reads both T (temperature) and P (precipitation) meteo data
    - Merges them into a single DataFrame
    - Handles API vs CSV fallback based on SAPPHIRE_API_ENABLED env var

    Parameters:
    -----------
    site_codes : list | None
        List of station codes to filter (used only for API source).
    start_date : str | None
        Start date filter (used only for API source).
    end_date : str | None
        End date filter (used only for API source).
    csv_path_t : str | None
        Path to temperature CSV file (used only for CSV fallback).
    csv_path_p : str | None
        Path to precipitation CSV file (used only for CSV fallback).
    forecast_dates : pd.DatetimeIndex | None
        Complete set of required daily forecast targets. Supplying it enables
        copying missing final-day weather values from the preceding day.

    Returns:
    --------
    pandas.DataFrame
        Merged meteo data with columns 'code', 'date', 'T' (temperature), 'P' (precipitation).

    Raises:
    -------
    SapphireAPIError
        If API is enabled but unavailable.
    FileNotFoundError
        If using CSV and files don't exist.
    """
    # Read temperature data
    t_data = fl.read_meteo_data(
        meteo_type="T",
        site_codes=site_codes,
        start_date=start_date,
        end_date=end_date,
        csv_path=csv_path_t,
    )
    # Rename 'value' column to 'T'
    t_data = t_data.rename(columns={"value": "T"})

    # Read precipitation data
    p_data = fl.read_meteo_data(
        meteo_type="P",
        site_codes=site_codes,
        start_date=start_date,
        end_date=end_date,
        csv_path=csv_path_p,
    )
    # Rename 'value' column to 'P'
    p_data = p_data.rename(columns={"value": "P"})

    # Merge temperature and precipitation data on code and date
    # Use inner join to only keep rows where both T and P have data
    merged_data = pd.merge(t_data, p_data, on=["code", "date"], how="inner")
    if forecast_dates is not None:
        final_rows = _last_weather_day_rows(t_data, p_data, forecast_dates)
        if not final_rows.empty:
            replace_rows = merged_data["date"].eq(forecast_dates[-1]) & merged_data["code"].isin(
                final_rows["code"]
            )
            merged_data = pd.concat([merged_data.loc[~replace_rows], final_rows], ignore_index=True)

    # Sort by code and date
    merged_data = merged_data.sort_values(by=["code", "date"])

    logger.info(f"Combined meteo data loaded: {len(merged_data)} records")
    logger.info(f"Date range: {merged_data['date'].min()} to {merged_data['date'].max()}")
    logger.info(f"Stations: {merged_data['code'].unique().tolist()}")

    return merged_data


# --------------------------------------------------------------------
# Identify hydroposts for forecast
# --------------------------------------------------------------------
def get_hydroposts_for_pentadal_and_decadal_forecasts():
    """
    Creates station lists for pentadal and decadal forecasts based on the
    hydroposts selected for forecasts by the user and the hydroposts available
    for ML predictions.

    Returns:
    rivers_to_predict_pentad: list of hydroposts selected for pentadal forecasts
    rivers_to_predict_decad: list of hydroposts selected for decadal forecasts
    hydroposts_available_for_ml_forecasting: DataFrame with hydroposts available for ML predictions with attributes from ieasyhydroforecast_config_hydroposts_available_for_ml_forecasts
    """
    # Create path to rivers available for ML predictions json file from environment variables
    rivers_to_predict_file = os.path.join(
        os.getenv("ieasyforecast_configuration_path"),
        os.getenv("ieasyhydroforecast_config_hydroposts_available_for_ml_forecasts"),
    )
    # Test if file exists
    if not os.path.exists(rivers_to_predict_file):
        raise FileNotFoundError(f"File {rivers_to_predict_file} not found.")

    # Read hydroposts_available_for_ml_forecasting from json file and store them in a list
    with open(rivers_to_predict_file) as json_file:
        config = json.load(json_file)
        # Normalize the nested JSON data
        stations_data = []
        for station_id, attributes in config["stationsID"].items():
            attributes["code"] = station_id
            stations_data.append(attributes)
        # Convert the list of dictionaries to a pandas DataFrame
        hydroposts_available_for_ml_forecasting = pd.DataFrame(stations_data)
        # Move the 'code' column to the first position
        hydroposts_available_for_ml_forecasting = hydroposts_available_for_ml_forecasting[
            ["code"]
            + [col for col in hydroposts_available_for_ml_forecasting.columns if col != "code"]
        ]
        logger.debug(
            "hydroposts_available_for_ml_forecasting[code]: %s",
            hydroposts_available_for_ml_forecasting["code"],
        )

    # Get gauges selected for pentadal forecasts
    rivers_selected_for_pentadal_forecasts_file = os.path.join(
        os.getenv("ieasyforecast_configuration_path"),
        os.getenv("ieasyforecast_config_file_station_selection"),
    )
    # Read rivers_selected_for_pentadal_forecasts from json file and store them in a list
    with open(rivers_selected_for_pentadal_forecasts_file) as json_file:
        config = json.load(json_file)
        rivers_selected_for_pentadal_forecasts = config["stationsID"]
        logger.debug(
            "rivers_selected_for_pentadal_forecasts: %s", rivers_selected_for_pentadal_forecasts
        )

    # Now filter the rivers availabale for forecasting for the ones that are selected for forecasting and write them to a list
    rivers_to_predict_pentad = list(
        set(hydroposts_available_for_ml_forecasting["code"])
        & set(rivers_selected_for_pentadal_forecasts)
    )
    logger.debug("rivers_to_predict_pentad: %s", rivers_to_predict_pentad)

    # Get gauges selected for decadal forecasts
    rivers_selected_for_decadal_forecasts_file = os.path.join(
        os.getenv("ieasyforecast_configuration_path"),
        os.getenv("ieasyforecast_config_file_station_selection_decad"),
    )
    # Read rivers_selected_for_decadal_forecasts from json file and store them in a list
    with open(rivers_selected_for_decadal_forecasts_file) as json_file:
        config = json.load(json_file)
        rivers_selected_for_decadal_forecasts = config["stationsID"]
        logger.debug(
            "rivers_selected_for_decadal_forecasts: %s", rivers_selected_for_decadal_forecasts
        )

    # Now filter the rivers availabale for forecasting for the ones that are selected for forecasting and write them to a list
    rivers_to_predict_decad = list(
        set(hydroposts_available_for_ml_forecasting["code"])
        & set(rivers_selected_for_decadal_forecasts)
    )
    logger.debug("rivers_to_predict_decad: %s", rivers_to_predict_decad)

    return (
        rivers_to_predict_pentad,
        rivers_to_predict_decad,
        hydroposts_available_for_ml_forecasting,
    )


# --------------------------------------------------------------------
# PET OUDIN
# --------------------------------------------------------------------
def calculate_pet_oudin(df_era5: pd.DataFrame, lat: float) -> np.array:
    # calculate the PET using the PE Oudin method
    df_era5 = df_era5.copy()
    temp = df_era5["T"]
    date = df_era5["date"]
    lat_unit = "deg"
    out_units = "mm/day"
    pet_oudin = PE_Oudin.pe_oudin(temp, date, lat, lat_unit, out_units)

    return pet_oudin


# --------------------------------------------------------------------
# DAYLIGHT HOURS
# --------------------------------------------------------------------
def get_daylight_hours(sun: Sun, date: pd.Timestamp) -> float:
    # get sunrise and sunset time
    sunrise = sun.get_sunrise_time(date)
    sunset = sun.get_sunset_time(date)
    # calculate the daylight hours
    daylight_hours = (sunset - sunrise).seconds / 3600

    return daylight_hours


def calculate_daylight_hours(lat: float, lon: float, df_era5: pd.DataFrame) -> pd.DataFrame:
    df_era5 = df_era5.copy()
    # create sun object
    sun = Sun(lat, lon)
    # apply the function to get the daylight hours
    daylight_hours = df_era5["date"].apply(lambda x: get_daylight_hours(sun, x))

    return daylight_hours


# --------------------------------------------------------------------
# HELPER FUNCTIONS
# --------------------------------------------------------------------
def get_codes_to_use(
    past_discharge: pd.DataFrame, era5: pd.DataFrame, static_features: pd.DataFrame
) -> list:
    # Extract unique codes from each DataFrame column
    codes_rivers = set(past_discharge["code"].unique())
    codes_era5 = set(era5["code"].unique())
    codes_static = set(static_features["code"].unique())

    # Find intersection of all three sets
    common_codes = codes_rivers & codes_era5 & codes_static

    # Convert the set back to a list
    return list(common_codes)


# --------------------------------------------------------------------------------
# MISSING DATA IMPUTATION
# --------------------------------------------------------------------------------


def gaps_imputation(df_discharge_org: pd.DataFrame) -> pd.DataFrame:
    """
    Imputation of gaps in the discharge data with simple linear interpolation
    Args:
    df_discharge_org: pd.DataFrame, dataframe with discharge data and dates (contains small gaps)

    Returns:
    df_discharge_interp: pd.DataFrame, dataframe with interpolated missing values
    """

    df_discharge_interp = df_discharge_org.copy()
    # interpolate the missing values
    df_discharge_interp["discharge"] = df_discharge_interp["discharge"].interpolate(method="linear")

    return df_discharge_interp


def check_for_nans(df: pd.DataFrame, threshhold: int) -> tuple[dict[str:bool], int]:
    """
    Check if there are any missing values in the dataframe and determine what type of missing values are present
    Args:
    df: pd.DataFrame, dataframe to check
    threshhold: int, threshhold for the number of missing values to exceed to not produce a forecast
                threshold is set to 30% of the length of the input chunk length (but atleast set to 3)

    Returns:
    dict:
        'exceeds_threshold':    bool, True if the number of missing values exceed the threshold -> no forecast is produced
        'nans_in_between':      bool, True if there are missing values in between the dataframe -> linear interpolation is used
        'nans_at_end':          bool, True if there are missing values at the end of the dataframe -> recursive imputation is used

    int: number of missing values at the end of the dataframe
    """

    sum_of_nans = df["discharge"].isnull().sum()

    exceeds_threshold = sum_of_nans > threshhold

    nans_at_at_end = 0
    # iterate over the last values of the dataframe
    for i in range(1, threshhold + 1):
        if np.isnan(df["discharge"].iloc[-i]):
            nans_at_at_end += 1
        else:
            break

    has_nan_at_the_end = nans_at_at_end > 0

    missing_values_in_between = sum_of_nans - nans_at_at_end

    has_nan_in_between = missing_values_in_between > 0

    return {
        "exceeds_threshold": exceeds_threshold,
        "nans_in_between": has_nan_in_between,
        "nans_at_end": has_nan_at_the_end,
    }, nans_at_at_end


def _interpolate_with_gap_limits(s, recent_mask, gap_limit_recent, gap_limit_past):
    """Linearly interpolate a daily Series, capping how long a gap may be.

    Consecutive-NaN runs longer than the per-position limit (recent vs past) are
    left as NaN. Leading/trailing NaNs are never extrapolated.
    """
    na = s.isna()
    run = na.groupby((~na).cumsum()).transform("sum")  # NaN-run length per element
    limit = np.where(recent_mask, gap_limit_recent, gap_limit_past)
    interp = s.interpolate(method="linear", limit_area="inside")
    return interp.where(~na | (run <= limit), s)  # keep NaN where gap too long


def fill_forcing_gaps(
    df: pd.DataFrame,
    reference_date,
    recent_day_threshold: int,
    gap_limit_recent: int,
    gap_limit_past: int,
    value_cols: tuple = ("P", "T"),
) -> pd.DataFrame:
    """Reindex forcing data to a continuous daily index per code and linearly
    interpolate short gaps in `value_cols`.

    Gaps within `recent_day_threshold` days of `reference_date` are filled only
    up to `gap_limit_recent` consecutive days; older gaps up to `gap_limit_past`.
    Larger gaps remain NaN. Handles both missing rows (via reindex) and NaN cells.

    Args:
        df: long-format forcing data with at least 'code', 'date', and value_cols.
        reference_date: anchor for the recent window (e.g. today).
        recent_day_threshold: size in days of the strict recent window.
        gap_limit_recent: max consecutive missing days interpolated in the recent window.
        gap_limit_past: max consecutive missing days interpolated for older data.
        value_cols: columns to interpolate. Defaults to ("P", "T").

    Returns:
        Long-format DataFrame, one continuous daily row per code, with gaps in
        value_cols interpolated subject to the limits above.
    """
    reference_date = pd.Timestamp(reference_date)
    recent_cutoff = reference_date - pd.Timedelta(days=recent_day_threshold)
    out = []
    for code, g in df.groupby("code"):
        g = g.copy()
        g["date"] = pd.to_datetime(g["date"])
        g = g.sort_values("date").set_index("date")
        g = g.reindex(pd.date_range(g.index.min(), g.index.max(), freq="D"))
        g["code"] = code
        recent_mask = g.index >= recent_cutoff
        for col in value_cols:
            g[col] = _interpolate_with_gap_limits(
                g[col], recent_mask, gap_limit_recent, gap_limit_past
            )
        out.append(g.rename_axis("date").reset_index())
    return pd.concat(out, ignore_index=True)


# --------------------------------------------------------------------
# WRITE OUTPUT TXT FILE
# --------------------------------------------------------------------
def write_output_txt(
    output_path: str,
    pentad_no_success: list[int],
    decadal_no_success: list[int],
    missing_values: dict,
    exceeds_threshhold: dict,
    nans_at_end: dict,
):
    """
    Write a summary of possible errors in the forecast to a txt file
    """

    # Test if output path exists, create it if not
    if not os.path.exists(output_path):
        os.makedirs(output_path)

    output_path = os.path.join(output_path, "response_ml_forecast.txt")

    with open(output_path, "w") as f:
        f.write(
            "Pentad Forecast was not successful for following codes: "
            + str(pentad_no_success)
            + "\n"
        )
        f.write("-----------------------------" + "\n")
        f.write(
            "Decadal Forecast was not successful for following codes: "
            + str(decadal_no_success)
            + "\n"
        )
        f.write("-----------------------------" + "\n")
        f.write("Input Contained Missing Values for following Codes: " + str(missing_values) + "\n")
        f.write("-----------------------------" + "\n")
        f.write(
            "Input Exceeded tolerated Number of Missing Values for following codes: "
            + str(exceeds_threshhold)
            + "\n"
        )
        f.write("-----------------------------" + "\n")
        f.write(
            "Following Codes have Nan-Values at the end -> Forecast will not be as accurate: "
            + str(nans_at_end)
            + "\n"
        )
        f.write("-----------------------------" + "\n")


# --------------------------------------------------------------------
# SAPPHIRE API INTEGRATION
# --------------------------------------------------------------------


def calculate_pentad_from_date(date) -> tuple:
    """
    Calculate pentad_in_month and pentad_in_year from a date.

    Args:
        date: datetime, pd.Timestamp, or string in 'YYYY-MM-DD' format

    Returns:
        tuple: (pentad_in_month, pentad_in_year) as integers
    """
    if isinstance(date, str):
        date = pd.to_datetime(date)
    elif isinstance(date, datetime.date) and not isinstance(date, datetime.datetime):
        date = pd.Timestamp(date)

    # Calculate pentad in month (1-6)
    pentad_in_month = min((date.day - 1) // 5 + 1, 6)

    # Calculate pentad in year (1-72)
    pentad_in_year = (date.month - 1) * 6 + pentad_in_month

    return pentad_in_month, pentad_in_year


def calculate_decad_from_date(date) -> tuple:
    """
    Calculate decad_in_month and decad_in_year from a date.

    Args:
        date: datetime, pd.Timestamp, or string in 'YYYY-MM-DD' format

    Returns:
        tuple: (decad_in_month, decad_in_year) as integers
    """
    if isinstance(date, str):
        date = pd.to_datetime(date)
    elif isinstance(date, datetime.date) and not isinstance(date, datetime.datetime):
        date = pd.Timestamp(date)

    # Calculate decad in month (1-3)
    decad_in_month = min((date.day - 1) // 10 + 1, 3)

    # Calculate decad in year (1-36)
    decad_in_year = (date.month - 1) * 3 + decad_in_month

    return decad_in_month, decad_in_year


# Maps internal model names (uppercase) to API ModelType values.
# Shared by _read_ml_forecasts_from_api() and _write_ml_forecast_to_api().
ML_MODEL_TYPE_MAP = {"TFT": "TFT", "TIDE": "TiDE", "TSMIXER": "TSMixer"}

ML_CANONICAL_CSV_COLUMNS = [
    "Q5",
    "Q10",
    "Q15",
    "Q20",
    "Q25",
    "Q30",
    "Q35",
    "Q40",
    "Q45",
    "Q50",
    "Q55",
    "Q60",
    "Q65",
    "Q70",
    "Q75",
    "Q80",
    "Q85",
    "Q90",
    "Q95",
    "date",
    "code",
    "forecast_date",
    "flag",
]


def normalize_ml_csv_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Filter DataFrame to canonical ML CSV columns, preserving column order."""
    return df[[c for c in ML_CANONICAL_CSV_COLUMNS if c in df.columns]]


def _forecast_issue_days(forecast_dates: pd.Series) -> pd.Series:
    return forecast_dates.map(lambda value: pd.to_datetime(value).date())


def exclude_maintenance_forecast_rows(
    data: pd.DataFrame, excluded_issues: frozenset[datetime.date]
) -> pd.DataFrame:
    """Keep maintenance proposals outside the reserved forecast issue dates."""
    if not excluded_issues or data.empty:
        return data
    return data.loc[~_forecast_issue_days(data["forecast_date"]).isin(excluded_issues)].copy()


def preserve_excluded_forecast_csv_rows(
    data: pd.DataFrame, path: str, excluded_issues: frozenset[datetime.date]
) -> pd.DataFrame:
    """Keep exactly the previous CSV rows for reserved issue dates."""
    if not excluded_issues:
        return data
    data = exclude_maintenance_forecast_rows(data, excluded_issues)
    try:
        previous = pd.read_csv(path, dtype=str, keep_default_na=False)
    except FileNotFoundError:
        return data
    preserved = previous.loc[_forecast_issue_days(previous["forecast_date"]).isin(excluded_issues)]
    if preserved.empty:
        return data
    combined = pd.concat([data, preserved], ignore_index=True)
    # Pandas writes mixed strings and timestamps with different date formats.
    for column in ("forecast_date", "date"):
        combined[column] = pd.to_datetime(combined[column], format="mixed")
    return combined.sort_values("forecast_date", key=_forecast_issue_days, kind="stable")


def get_permitted_station_codes() -> set[str] | None:
    """Load org-scoped station codes from config files.

    Reads station codes from the pentad and decad config files
    specified by environment variables. Returns the union of both.

    Returns:
        Set of station code strings, or None if config is unavailable
        (missing env vars, missing files, malformed JSON). None signals
        "no filter available" — callers should fall back to reading all
        codes. An empty set means "org has no stations configured".
    """
    try:
        config_path = os.path.join(
            os.getenv("ieasyforecast_configuration_path", ""),
            os.getenv("ieasyforecast_config_file_station_selection", ""),
        )
        with open(config_path) as f:
            permitted_codes: set[str] = {str(c) for c in json.load(f).get("stationsID", [])}
        decad_file = os.getenv("ieasyforecast_config_file_station_selection_decad", "")
        if decad_file:
            decad_path = os.path.join(os.getenv("ieasyforecast_configuration_path", ""), decad_file)
            if os.path.exists(decad_path):
                with open(decad_path) as f:
                    permitted_codes |= {str(c) for c in json.load(f).get("stationsID", [])}
        return permitted_codes
    except Exception:
        logger.debug("Could not load org-scoped station config")
        return None


_API_PAGE_SIZE = 5000  # rows per page; balances request count vs. payload size


def _read_ml_forecasts_from_api(
    model_type: str,
    horizon_type: str,
    start_date: str | None = None,
    end_date: str | None = None,
    code: str | None = None,
    timeout: int = 30,
) -> pd.DataFrame:
    """Read ML forecasts from the SAPPHIRE postprocessing API.

    Paginates automatically — safe for large result sets.

    Returns a DataFrame with columns matching the CSV schema:
        code, date (target), forecast_date, flag, Q5, Q25, Q50, Q75, Q95.
    Returns an empty DataFrame if the API is unavailable or returns no records.

    Args:
        model_type: "TFT", "TIDE", or "TSMIXER"
        horizon_type: "pentad" or "decade" — used only for log messages
            (API query always uses horizon="day" since ML stores daily targets)
        start_date: ISO date string for forecast_date (issue date) filter
        end_date: ISO date string for forecast_date (issue date) filter
        code: station code to filter; None means all codes
        timeout: Request timeout in seconds per API call (default: 30)
    """
    if not SAPPHIRE_API_AVAILABLE:
        logger.warning("sapphire-api-client not installed; cannot read ML forecasts from API")
        return pd.DataFrame()

    api_enabled = os.getenv("SAPPHIRE_API_ENABLED", "true").lower() == "true"
    if not api_enabled:
        return pd.DataFrame()

    api_url = os.getenv("SAPPHIRE_API_URL", "http://localhost:8000")
    client = SapphirePostprocessingClient(base_url=api_url, timeout=timeout)

    try:
        if not client.readiness_check():
            logger.warning(
                "SAPPHIRE API at %s is not ready; cannot read ML forecasts",
                api_url,
            )
            return pd.DataFrame()
    except Exception as exc:
        logger.warning("SAPPHIRE API readiness check failed: %s", exc)
        return pd.DataFrame()

    api_model_type = ML_MODEL_TYPE_MAP.get(model_type.upper(), model_type)

    # Paginate to avoid silent truncation
    pages: list[pd.DataFrame] = []
    skip = 0
    try:
        while True:
            page = client.read_short_term_forecasts(
                horizon="day",
                model=api_model_type,
                code=code,
                start_date=start_date,
                end_date=end_date,
                skip=skip,
                limit=_API_PAGE_SIZE,
            )
            if page.empty:
                break
            pages.append(page)
            if len(page) < _API_PAGE_SIZE:
                break  # last page
            skip += _API_PAGE_SIZE
    except Exception as exc:
        logger.warning("Failed to read ML forecasts from API: %s", exc)
        return pd.DataFrame()

    if not pages:
        return pd.DataFrame()

    df = pd.concat(pages, ignore_index=True)
    logger.info(
        "Read %d %s %s forecast rows from API",
        len(df),
        model_type,
        horizon_type,
    )

    # Rename API columns → CSV schema.
    # CSV convention: "forecast_date" = issue date, "date" = target date.
    # API convention: "date" = issue date, "target" = target date.
    df = df.rename(
        columns={
            "date": "forecast_date",
            "target": "date",
            "q05": "Q5",
            "q25": "Q25",
            "forecasted_discharge": "Q50",
            "q75": "Q75",
            "q95": "Q95",
        }
    )
    df["forecast_date"] = pd.to_datetime(df["forecast_date"])
    df["date"] = pd.to_datetime(df["date"])
    canonical = [c for c in ML_CANONICAL_CSV_COLUMNS if c in df.columns]
    df = df[canonical]
    return df


# Hindcast rows use flag 3 or 4 (hindcast_ML_models.py:470-478); operational
# rows use flag 0, 1, 2 (make_forecast.py). Used by the ML-027 overwrite
# guard in _write_ml_forecast_to_api() to identify which incoming rows need
# protection-checking before they can replace an existing row.
_HINDCAST_FLAGS = (3, 4)


def _fetch_operational_flag0_keys(
    client: "SapphirePostprocessingClient",
    api_model_type: str,
    start_date: str,
    end_date: str,
) -> set[tuple[str, str, str]]:
    """Fetch the (code, forecast_date, target_date) keys of existing flag=0
    operational forecasts for a model, over a forecast_date (issue date) span.

    Used by the ML-027 overwrite guard: an incoming hindcast row must not be
    allowed to replace a key that already holds a flag=0 operational
    forecast. This reads via the client directly rather than through
    ``_read_ml_forecasts_from_api``, because that helper returns an empty
    DataFrame indistinguishably for "no records", "readiness failure" and
    "exception" — which would let a transient read failure be read as
    "nothing to protect". Here, any failure to complete the read raises
    instead, so the guard fails closed.

    Args:
        client: An already-constructed, ready SapphirePostprocessingClient.
        api_model_type: Model name in API form (e.g. "TiDE").
        start_date: ISO date string, inclusive lower bound on forecast_date.
        end_date: ISO date string, inclusive upper bound on forecast_date.

    Returns:
        Set of (code, forecast_date, target_date) tuples, each an ISO
        "%Y-%m-%d" string, for rows currently stored with flag=0.

    Raises:
        SapphireAPIError: If the read could not be completed successfully.
    """
    pages: list[pd.DataFrame] = []
    skip = 0
    try:
        while True:
            page = client.read_short_term_forecasts(
                horizon="day",
                model=api_model_type,
                start_date=start_date,
                end_date=end_date,
                skip=skip,
                limit=_API_PAGE_SIZE,
            )
            if page.empty:
                break
            pages.append(page)
            if len(page) < _API_PAGE_SIZE:
                break  # last page
            skip += _API_PAGE_SIZE

        if not pages:
            return set()

        protected = pd.concat(pages, ignore_index=True)
        flag0 = protected[protected["flag"] == 0]
        return {
            (
                str(int(row["code"])),
                pd.to_datetime(row["date"]).strftime("%Y-%m-%d"),
                pd.to_datetime(row["target"]).strftime("%Y-%m-%d"),
            )
            for _, row in flag0.iterrows()
        }
    except Exception as exc:
        raise SapphireAPIError(
            "ML-027 overwrite guard: failed to read existing operational "
            f"forecasts (model={api_model_type}, {start_date}..{end_date}): {exc}"
        ) from exc


def _write_ml_forecast_to_api(data: pd.DataFrame, horizon_type: str, model_type: str) -> bool:
    """
    Write ML forecasts to SAPPHIRE postprocessing API.

    All daily forecasts are stored with horizon_type="day" regardless of
    the caller's horizon_type. The horizon_type parameter is retained for
    backward compatibility but is informational only — it indicates whether
    the caller is producing pentad or decade forecasts, but storage always
    uses "day" with day-of-year horizon values.

    Three-way contract (ML-021):
        - Returns True only when rows were actually written (API accepted
          the request and stored a positive count).
        - Returns False for a benign no-op: nothing to send, the client
          library is not installed, or SAPPHIRE_API_ENABLED=false.
        - Raises SapphireAPIError for a genuine delivery failure: the API
          is unreachable (readiness check fails), or the API accepted the
          request but stored zero records.

    ML-027 overwrite guard: the upsert key (horizon_type, code, model_type,
    date, target) does not include flag, so an unfiltered hindcast write
    (flag 3 or 4) could otherwise replace an existing flag=0 operational
    row's quantiles and flag. If `data` contains any flag 3/4 rows, this
    function reads the currently-stored flag=0 keys for this model over the
    incoming rows' forecast_date span and drops any hindcast row that would
    collide with one, logging the count at WARNING. The guard fails closed
    on read errors, timeouts, and an unreachable API: if the protection read
    cannot be completed, this raises SapphireAPIError and writes nothing. A
    successful-but-empty protection read (e.g. an HTTP 200 with no matching
    rows) is treated as "nothing to protect", not as a read failure — it
    does not by itself block the write. If `data` contains no flag 3/4 rows,
    none of this runs and behavior is identical to before this guard
    existed. This is a read-then-write check: it holds absent a concurrent
    operational writer. A flag=3 hindcast row replacing an existing flag=4
    hindcast row is not guarded — only flag=0 operational rows are
    protected.

    Args:
        data: DataFrame with ML forecast data. Expected columns:
            - code: station code
            - date: target date (when forecast is for)
            - forecast_date: when the forecast was made
            - flag: quality flag (0=ok, 1=NaN, 2=error; hindcast uses 3/4)
            - Q5, Q25, Q50, Q75, Q95: quantile predictions
        horizon_type: Informational only. Indicates whether the caller is
            producing pentad or decade forecasts. Storage always uses "day".
        model_type: ML model name (TFT, TIDE, TSMIXER)

    Returns:
        bool: True if rows were written, False for a benign no-op.

    Raises:
        SapphireAPIError: If the API is unreachable, the protection read
            for the ML-027 guard fails, the write call raised, or the API
            accepted the request but stored no records.
    """
    # "Nothing to send" is evaluated before anything about the API's state
    # (client availability, SAPPHIRE_API_ENABLED, readiness_check) — we
    # cannot have failed to deliver something we never had. This was
    # previously an INFO log below the record-building loop, which sat
    # beneath a WARNING-capped root logger (see the logging.getLogger()
    # .setLevel(logging.WARNING) near the top of this module), so the
    # condition was completely invisible in production. Log at WARNING.
    if data.empty:
        logger.warning(
            "No ML forecast records to write to API (%s, %s): input is empty",
            model_type,
            horizon_type,
        )
        return False

    if not SAPPHIRE_API_AVAILABLE:
        logger.warning("sapphire-api-client not installed, skipping ML forecast API write")
        return False

    # Check if API writing is enabled (default: enabled)
    api_enabled = os.getenv("SAPPHIRE_API_ENABLED", "true").lower() == "true"
    if not api_enabled:
        logger.info("SAPPHIRE API writing disabled via SAPPHIRE_API_ENABLED=false")
        return False

    # Get API URL from environment
    api_url = os.getenv("SAPPHIRE_API_URL", "http://localhost:8000")

    client = SapphirePostprocessingClient(base_url=api_url, batch_size=1)

    # Health check - a genuine delivery failure, not a benign skip.
    if not client.readiness_check():
        raise SapphireAPIError(
            f"Failed to write ML forecast to API at {api_url}: API not ready "
            f"(model={model_type}, horizon={horizon_type})"
        )

    # Map model type to API format (shared constant)
    api_model_type = ML_MODEL_TYPE_MAP.get(model_type.upper(), model_type)

    # ML-027 overwrite guard: only runs when the incoming frame actually
    # contains hindcast rows (flag 3/4). Operational-only writes take none
    # of this path and see no behavior change, including no extra read.
    # Normalize the same way the record builder coerces `flag` below
    # (`int(row["flag"]) if pd.notna(row.get("flag")) else None`) so that a
    # value which will be *written* as 3 or 4 (e.g. the string "3", or a
    # float like 3.5/4.9 that int() truncates to 3/4) is also *guarded* as
    # 3 or 4 -- an unnormalized `.isin(_HINDCAST_FLAGS)` check would miss
    # those and let them bypass the guard. A value that cannot be coerced
    # to int is not a hindcast flag as far as this guard is concerned --
    # treat it as unguarded (None) rather than raising, matching what the
    # frame would have done before this guard existed (drop_duplicates
    # would have discarded an earlier colliding row without ever coercing
    # its flag).
    def _coerce_flag_for_guard(f):
        if pd.isna(f):
            return None
        try:
            return int(f)
        except (TypeError, ValueError, OverflowError):
            return None

    if "flag" in data.columns:
        coerced_flags = data["flag"].apply(_coerce_flag_for_guard)
        hindcast_mask = coerced_flags.isin(_HINDCAST_FLAGS)
    else:
        hindcast_mask = None
    if hindcast_mask is not None and hindcast_mask.any():
        # Select and drop by integer position, not index label: callers
        # build `data` via pd.concat, which can produce duplicate index
        # labels, and a label-based `.drop(index=...)` would remove every
        # row sharing a protected row's label -- including unrelated
        # operational rows.
        hindcast_positions = np.flatnonzero(hindcast_mask.to_numpy())
        hindcast_rows = data.iloc[hindcast_positions]

        # Parse forecast_date per row, exactly as the record-building loop
        # below does (`pd.to_datetime(row["forecast_date"])`), rather than
        # via a Series-level `pd.to_datetime(hindcast_rows["forecast_date"])`.
        # The Series-level form infers ONE format for the whole column from
        # its first value, which can silently misparse other rows on
        # ambiguous input (e.g. a column mixing '13/06/2024' and
        # '06/07/2024' infers dayfirst=True and reads the second as July 6,
        # while per-row parsing reads it as June 7 -- the same value the
        # writer below stores it as). Using the same per-row parse for both
        # the guard's date span and its row keys keeps them from disagreeing
        # by construction.
        def _guard_forecast_date(row: pd.Series) -> pd.Timestamp:
            return pd.to_datetime(row["forecast_date"])

        forecast_date_values = [_guard_forecast_date(row) for _, row in hindcast_rows.iterrows()]
        guard_start = min(forecast_date_values).strftime("%Y-%m-%d")
        guard_end = max(forecast_date_values).strftime("%Y-%m-%d")

        protected_keys = _fetch_operational_flag0_keys(
            client, api_model_type, guard_start, guard_end
        )

        def _row_key(row: pd.Series) -> tuple[str, str, str]:
            return (
                str(int(row["code"])),
                _guard_forecast_date(row).strftime("%Y-%m-%d"),
                pd.to_datetime(row["date"]).strftime("%Y-%m-%d"),
            )

        protected_positions = [
            pos for pos in hindcast_positions if _row_key(data.iloc[pos]) in protected_keys
        ]
        if protected_positions:
            logger.warning(
                "ML-027 guard: skipping %d hindcast row(s) that would overwrite "
                "an existing flag=0 operational forecast (%s, %s)",
                len(protected_positions),
                model_type,
                horizon_type,
            )
            keep_mask = np.ones(len(data), dtype=bool)
            keep_mask[protected_positions] = False
            data = data[keep_mask]

    # Deduplicate by the DB unique key (horizon_type, code, model_type, date,
    # target) before building records.  Within a single call horizon_type and
    # model_type are constant, so (code, forecast_date, date) is sufficient.
    # Keeps last occurrence so the most-recent data wins — matching the CSV
    # dedup convention used elsewhere (e.g. make_forecast.py:190).
    n_before = len(data)
    data = data.drop_duplicates(subset=["code", "forecast_date", "date"], keep="last")
    n_dropped = n_before - len(data)
    if n_dropped > 0:
        logger.warning(
            "Dropped %d duplicate rows before API write (%s, %s)",
            n_dropped,
            model_type,
            horizon_type,
        )

    # Prepare records for API — always stored as horizon_type="day"
    records = []
    for _, row in data.iterrows():
        # Get dates
        target_date = pd.to_datetime(row["date"])
        forecast_date = pd.to_datetime(row["forecast_date"])

        # Day-of-year for horizon values (1-366)
        day_of_year = target_date.timetuple().tm_yday

        # Map quantile columns (ML uses Q5, Q25, etc.; API uses q05, q25, etc.)
        record = {
            "horizon_type": "day",
            "code": str(int(row["code"])),
            "model_type": api_model_type,
            "date": forecast_date.strftime("%Y-%m-%d"),
            "target": target_date.strftime("%Y-%m-%d"),
            "flag": int(row["flag"]) if pd.notna(row.get("flag")) else None,
            "horizon_value": day_of_year,
            "horizon_in_year": day_of_year,
            "q05": float(row["Q5"]) if pd.notna(row.get("Q5")) else None,
            "q25": float(row["Q25"]) if pd.notna(row.get("Q25")) else None,
            "q75": float(row["Q75"]) if pd.notna(row.get("Q75")) else None,
            "q95": float(row["Q95"]) if pd.notna(row.get("Q95")) else None,
            "forecasted_discharge": float(row["Q50"]) if pd.notna(row.get("Q50")) else None,
        }
        records.append(record)

    # Second, narrower emptiness check: the top-of-function check covers an
    # empty input DataFrame, but dedup/record-building can still leave an
    # empty record list from a non-empty input. Same benign outcome.
    if not records:
        logger.warning(
            "No ML forecast records to write to API (%s, %s): record list is empty "
            "after dedup/build",
            model_type,
            horizon_type,
        )
        return False

    # Write to API. A zero/falsy count means the API accepted the request
    # but stored nothing — a genuine delivery failure, not a success. The
    # success log/print below must not run in that case (this was the
    # reported bug: "Successfully wrote 0 ML forecast records").
    count = client.write_forecasts(records)
    if not count:
        raise SapphireAPIError(
            f"SAPPHIRE API at {api_url} accepted the write request but stored "
            f"no records (model={model_type}, horizon={horizon_type})"
        )

    logger.info(
        f"Successfully wrote {count} ML forecast records to SAPPHIRE API ({model_type}, {horizon_type})"
    )
    print(
        f"SAPPHIRE API: Successfully wrote {count} ML forecast records ({model_type}, {horizon_type})"
    )
    return True


def _write_ml_daily_forecast_to_api(data: pd.DataFrame, model_type: str) -> bool:
    """Write daily-resolution forecasts to API with horizon_type='day'.

    Used by the decad pipeline to write 11 daily predictions as
    day-level records for Tier 2 skill metric computation.

    Args:
        data: DataFrame with ML forecast data. Expected columns:
            code, date (target date), forecast_date, flag,
            Q5, Q25, Q50, Q75, Q95.
        model_type: ML model name (TFT, TIDE, TSMIXER).

    Returns:
        True if successful, False otherwise.
    """
    if not SAPPHIRE_API_AVAILABLE:
        logger.warning("sapphire-api-client not installed, skipping ML daily forecast API write")
        return False

    api_enabled = os.getenv("SAPPHIRE_API_ENABLED", "true").lower() == "true"
    if not api_enabled:
        logger.info("SAPPHIRE API writing disabled via SAPPHIRE_API_ENABLED=false")
        return False

    api_url = os.getenv("SAPPHIRE_API_URL", "http://localhost:8000")
    client = SapphirePostprocessingClient(base_url=api_url, batch_size=1)

    if not client.readiness_check():
        logger.warning(
            "SAPPHIRE API at %s is not ready, skipping ML daily forecast write",
            api_url,
        )
        return False

    model_type_map = {
        "TFT": "TFT",
        "TIDE": "TiDE",
        "TSMIXER": "TSMixer",
    }
    api_model_type = model_type_map.get(model_type.upper(), model_type)

    # Deduplicate by the DB unique key before building records.
    n_before = len(data)
    data = data.drop_duplicates(subset=["code", "forecast_date", "date"], keep="last")
    n_dropped = n_before - len(data)
    if n_dropped > 0:
        logger.warning(
            "Dropped %d duplicate rows before daily API write (%s)",
            n_dropped,
            model_type,
        )

    records = []
    for _, row in data.iterrows():
        target_date = pd.to_datetime(row["date"])
        forecast_date = pd.to_datetime(row["forecast_date"])
        day_of_year = target_date.timetuple().tm_yday

        record = {
            "horizon_type": "day",
            "code": str(int(row["code"])),
            "model_type": api_model_type,
            "date": forecast_date.strftime("%Y-%m-%d"),
            "target": target_date.strftime("%Y-%m-%d"),
            "flag": (int(row["flag"]) if pd.notna(row.get("flag")) else None),
            "horizon_value": day_of_year,
            "horizon_in_year": day_of_year,
            "q05": (float(row["Q5"]) if pd.notna(row.get("Q5")) else None),
            "q25": (float(row["Q25"]) if pd.notna(row.get("Q25")) else None),
            "q75": (float(row["Q75"]) if pd.notna(row.get("Q75")) else None),
            "q95": (float(row["Q95"]) if pd.notna(row.get("Q95")) else None),
            "forecasted_discharge": (float(row["Q50"]) if pd.notna(row.get("Q50")) else None),
        }
        # Skip records where Q50 is NaN — writing null discharge
        # creates phantom rows that mask real gaps in gap detectors.
        if pd.isna(row.get("Q50")):
            continue
        records.append(record)

    if records:
        count = client.write_forecasts(records)
        logger.info(
            "Successfully wrote %d ML daily forecast records to SAPPHIRE API (%s)",
            count,
            model_type,
        )
        return True
    else:
        logger.info("No ML daily forecast records to write to API")
        return False


def _check_ml_forecast_consistency(
    csv_data: pd.DataFrame, horizon_type: str, model_type: str
) -> bool:
    """
    Check consistency between ML forecast data in CSV and API.

    This function reads back from the API after a write and compares with CSV data
    to verify data integrity. Only enabled when SAPPHIRE_CONSISTENCY_CHECK=true.

    Args:
        csv_data: DataFrame with forecast data from CSV
        horizon_type: Either "pentad" or "decade"
        model_type: ML model name (TFT, TIDE, TSMIXER)

    Returns:
        bool: True if data is consistent, False otherwise
    """
    # Check if consistency checking is enabled
    consistency_check = os.getenv("SAPPHIRE_CONSISTENCY_CHECK", "false").lower() == "true"
    if not consistency_check:
        return True

    if not SAPPHIRE_API_AVAILABLE:
        logger.warning("sapphire-api-client not installed, skipping consistency check")
        return True

    api_url = os.getenv("SAPPHIRE_API_URL", "http://localhost:8000")
    client = SapphirePostprocessingClient(base_url=api_url)

    # Map model type to API format (shared constant)
    api_model_type = ML_MODEL_TYPE_MAP.get(model_type.upper(), model_type)

    # Get the date range from CSV data
    csv_data = csv_data.copy()
    csv_data["forecast_date"] = pd.to_datetime(csv_data["forecast_date"])
    latest_date = csv_data["forecast_date"].max()

    # Read from API - only latest forecast date, scoped to org's station codes
    try:
        codes = csv_data["code"].unique().tolist() if "code" in csv_data.columns else []
        if codes:
            frames = []
            for code in codes:
                try:
                    page = client.read_forecasts(
                        horizon=horizon_type,
                        code=code,
                        model=api_model_type,
                        start_date=latest_date.strftime("%Y-%m-%d"),
                        end_date=latest_date.strftime("%Y-%m-%d"),
                    )
                    if not page.empty:
                        frames.append(page)
                except Exception as e:
                    logger.warning("Failed to read forecasts for code %s: %s", code, e)
            api_data = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        else:
            # Fallback: no codes available, read all (original behavior)
            api_data = client.read_forecasts(
                horizon=horizon_type,
                model=api_model_type,
                start_date=latest_date.strftime("%Y-%m-%d"),
                end_date=latest_date.strftime("%Y-%m-%d"),
            )
    except Exception as e:
        logger.warning(f"Failed to read from API for consistency check: {e}")
        return True  # Don't fail on read errors

    if api_data.empty:
        logger.warning(f"No API data found for consistency check ({model_type}, {horizon_type})")
        return True

    # Track consistency
    is_consistent = True

    # Filter CSV to latest forecast date for comparison
    csv_latest = csv_data[csv_data["forecast_date"] == latest_date].copy()

    # Check row counts
    if len(api_data) != len(csv_latest):
        logger.warning(
            f"ML forecast consistency check: Row count mismatch. "
            f"API has {len(api_data)} rows, CSV has {len(csv_latest)} rows"
        )
        is_consistent = False

    # Convert API data for comparison
    api_data["code"] = api_data["code"].astype(str)
    csv_latest["code"] = csv_latest["code"].astype(str)
    api_data["target"] = pd.to_datetime(api_data["target"])
    csv_latest["date"] = pd.to_datetime(csv_latest["date"])

    # Merge on code and target date
    merged = csv_latest.merge(
        api_data,
        left_on=["code", "date"],
        right_on=["code", "target"],
        how="outer",
        suffixes=("_csv", "_api"),
        indicator=True,
    )

    # Check for rows only in CSV
    only_csv = merged[merged["_merge"] == "left_only"]
    if len(only_csv) > 0:
        logger.warning(f"ML forecast consistency check: {len(only_csv)} rows in CSV but not in API")
        is_consistent = False

    # Check for rows only in API
    only_api = merged[merged["_merge"] == "right_only"]
    if len(only_api) > 0:
        logger.warning(f"ML forecast consistency check: {len(only_api)} rows in API but not in CSV")
        is_consistent = False

    # Check value mismatches for matching rows
    both = merged[merged["_merge"] == "both"]
    if len(both) > 0:
        # Compare forecasted_discharge (median forecast value)
        mismatches = []
        for _, row in both.iterrows():
            csv_q50 = row.get("Q50")
            api_fd = row.get("forecasted_discharge")
            if pd.notna(csv_q50) and pd.notna(api_fd) and abs(csv_q50 - api_fd) > 0.001:
                # Get the target date from either merged column
                target_date = (
                    row.get("target") if pd.notna(row.get("target")) else row.get("date_csv")
                )
                mismatches.append(
                    {
                        "code": row["code"],
                        "target_date": target_date,
                        "csv_q50": csv_q50,
                        "api_fd": api_fd,
                    }
                )

        if mismatches:
            logger.warning(
                f"ML forecast consistency check: {len(mismatches)} value mismatches found"
            )
            for m in mismatches[:5]:  # Log first 5
                logger.warning(
                    f"  Code {m['code']}, target {m['target_date']}: CSV={m['csv_q50']}, API={m['api_fd']}"
                )
            is_consistent = False

    if is_consistent:
        logger.info(f"ML forecast consistency check passed ({model_type}, {horizon_type})")

    return is_consistent


_CANONICAL_GENERATION_MODELS: frozenset[str] = frozenset({"TFT", "TIDE", "TSMIXER"})


def canonical_ml_mode(model: str, requested_mode: str) -> str:
    """Return canonical generation mode for asset selection and target count.

    TFT, TiDE, and TSMixer always return "DECAD" regardless of requested_mode,
    producing 11 targets and using the _Decad scaler assets. ARIMA and other
    models return requested_mode unchanged. Empty/None inputs pass through so
    callers can still validate mode before this call.
    """
    if not model or not requested_mode:
        return requested_mode
    if model.upper() in _CANONICAL_GENERATION_MODELS:
        return "DECAD"
    return requested_mode


# ─── Recovery preview: strict reader helpers (P1a, read-only) ────────────────

# One (issue_date, model, code) unit has at most 11 daily target rows.
# Responses exceeding this bound indicate a bad query, data-model mismatch,
# or a runaway loop — block rather than accumulate unboundedly.
_MAX_RECOVERY_UNIT_ROWS: int = 11


class RecoveryReadError(Exception):
    """Raised when a strict unit read for recovery preview fails or is incomplete.

    Distinguishes a confirmed-empty API response (empty DataFrame returned)
    from a transport failure, mid-stream page failure, or malformed response
    (this exception raised). Callers must treat RecoveryReadError as "cannot
    determine eligibility" and block the unit, not treat it as "no rows".
    """


def read_unit_for_recovery_preview(
    client,
    api_model_type: str,
    issue_date: str,
    code: str,
    page_size: int = _API_PAGE_SIZE,
) -> pd.DataFrame:
    """Read all DAY rows for (issue_date, model, code), retaining API column names.

    Unlike _read_ml_forecasts_from_api this helper:
    - Does NOT rename any column (date = issue date, target = target date,
      q05/q25/forecasted_discharge/q75/q95 as returned by the API).
    - Raises RecoveryReadError on any transport error, including failure that
      occurs after the first page has already been received.
    - Returns an empty DataFrame ONLY when the API confirms no rows exist
      (HTTP 200 with zero rows on the first page).
    - Enforces a bounded read: responses exceeding _MAX_RECOVERY_UNIT_ROWS rows
      raise RecoveryReadError rather than accumulating indefinitely.

    Args:
        client: SapphirePostprocessingClient, already constructed and ready.
        api_model_type: API-format model name ("TFT", "TiDE", "TSMixer").
        issue_date: ISO date string; used as both start_date and end_date.
        code: Station code string.
        page_size: Rows per pagination page. Must be a positive integer.

    Returns:
        DataFrame with raw API column names. Empty DataFrame on confirmed-empty
        response (no rows exist for this unit).

    Raises:
        RecoveryReadError: page_size ≤ 0, transport error, mid-stream failure,
            or response exceeds the expected fan bound (_MAX_RECOVERY_UNIT_ROWS).
    """
    if page_size <= 0:
        raise RecoveryReadError(f"page_size must be a positive integer, got {page_size!r}")

    # Required fields must be present as dict keys in every row of the raw JSON
    # response.  Calling client.read_short_term_forecasts() converts None values
    # to NaN via pd.DataFrame, making explicit-null eligibility indistinguishable
    # from a field that was never present.  Using _get() preserves key presence.
    _REQUIRED_UNIT_COLS = frozenset(
        {
            "horizon_type",
            "code",
            "model_type",
            "date",
            "target",
            "flag",
            "q05",
            "q25",
            "forecasted_discharge",
            "q75",
            "q95",
        }
    )
    all_rows: list[dict] = []
    skip = 0
    total_rows = 0
    try:
        while True:
            raw = client._get(
                "/forecast/",
                params={
                    "horizon": "day",
                    "model": api_model_type,
                    "code": code,
                    "start_date": issue_date,
                    "end_date": issue_date,
                    "skip": skip,
                    "limit": page_size,
                },
            )
            if not isinstance(raw, list):
                raise RecoveryReadError(
                    f"Malformed response: expected list, got {type(raw).__name__!r} for unit "
                    f"(model={api_model_type}, code={code}, issue={issue_date})"
                )
            if len(raw) == 0:
                break
            # Validate every row as a dict with all required keys BEFORE accumulation.
            # pd.concat would fill missing keys with NaN, silently producing candidates
            # from rows with absent fields.
            for row_idx, item in enumerate(raw):
                if not isinstance(item, dict):
                    raise RecoveryReadError(
                        f"Malformed row {row_idx} at skip={skip}: expected dict, "
                        f"got {type(item).__name__!r} for unit "
                        f"(model={api_model_type}, code={code}, issue={issue_date})"
                    )
                _missing_keys = _REQUIRED_UNIT_COLS - set(item.keys())
                if _missing_keys:
                    raise RecoveryReadError(
                        f"Row {row_idx} at skip={skip} missing required fields "
                        f"{sorted(_missing_keys)} for unit "
                        f"(model={api_model_type}, code={code}, issue={issue_date})"
                    )
            total_rows += len(raw)
            if total_rows > _MAX_RECOVERY_UNIT_ROWS:
                raise RecoveryReadError(
                    f"Response exceeded expected fan bound of {_MAX_RECOVERY_UNIT_ROWS} rows "
                    f"for unit (model={api_model_type}, code={code}, issue={issue_date}); "
                    f"got {total_rows} rows"
                )
            all_rows.extend(raw)
            if len(raw) < page_size:
                break  # last page
            skip += page_size
    except RecoveryReadError:
        raise
    except Exception as exc:
        if all_rows:
            # Failed after receiving data — result is incomplete
            raise RecoveryReadError(
                f"Read failed mid-stream for unit (model={api_model_type}, "
                f"code={code}, issue={issue_date}) after receiving {len(all_rows)} row(s): {exc}"
            ) from exc
        raise RecoveryReadError(
            f"Read failed for unit (model={api_model_type}, code={code}, issue={issue_date}): {exc}"
        ) from exc

    if not all_rows:
        return pd.DataFrame()
    return pd.DataFrame(all_rows)
