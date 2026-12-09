# USAGE: SAPPHIRE_OPDEV_ENV=True python snow_data_operational.py

# --------------------------------------------------------------------
# Import Libraries
# --------------------------------------------------------------------
import logging
import os
import sys
from datetime import datetime, timedelta
from logging.handlers import TimedRotatingFileHandler

# Custom Script for Data Gateway
import dg_utils
import pandas as pd

# Note that the sapphire data gateway client is currently a private repository
# Access to the repository is required to install the package
# Further, access to the data gateway through an API key is required to use the
# client. The API key is stored in a .env file in the root directory of the project.
# The forecast tools can be used without access to the sapphire data gateay but
# the full power of the tools is only available with access to the data gateway.
# pip install git+https://github.com/hydrosolutions/sapphire-dg-client.git
from recap_gateway import RecapForcingError, RecapGateway, recap_snow_variables, use_recap_gateway
from sapphire_dg_client import snow_model

# SAPPHIRE API client for writing to the SAPPHIRE preprocessing API
try:
    from sapphire_api_client import SapphireAPIError, SapphirePreprocessingClient

    SAPPHIRE_API_AVAILABLE = True
except ImportError:
    SAPPHIRE_API_AVAILABLE = False
    SapphirePreprocessingClient = None
    SapphireAPIError = Exception

# Local libraries
# Local libraries, installed with pip install -e ./iEasyHydroForecast
# Get the absolute path of the directory containing the current script
script_dir = os.path.dirname(os.path.abspath(__file__))

# Construct the path to the iEasyHydroForecast directory
forecast_dir = os.path.join(script_dir, "..", "iEasyHydroForecast")
# print(script_dir)
# print(forecast_dir)

# Add the forecast directory to the Python path
sys.path.append(forecast_dir)

# Import the setup_library module from the iEasyHydroForecast package
import setup_library as sl

# Set up logging
# Configure the logging level and formatter
logging.basicConfig(level=logging.INFO)
formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")

# Create the logs directory if it doesn't exist
if not os.path.exists("logs"):
    os.makedirs("logs")

# Create a file handler to write logs to a file
# A new log file is created every <interval> day at <when>. It is kept for <backupCount> days.
file_handler = TimedRotatingFileHandler("logs/log", when="midnight", interval=1, backupCount=30)
file_handler.setFormatter(formatter)

# Create a stream handler to print logs to the console
console_handler = logging.StreamHandler()
console_handler.setFormatter(formatter)

# Get the root logger and add the handlers to it
logger = logging.getLogger()
logger.handlers = []
logger.addHandler(file_handler)
logger.addHandler(console_handler)
logger.setLevel(logging.INFO)


def _check_snow_consistency(csv_data: pd.DataFrame, snow_type: str, hru_code: str) -> bool:
    """
    Check consistency between CSV data and API data for snow.

    Reads back from the API and compares with the CSV data that was
    written. Enabled via SAPPHIRE_CONSISTENCY_CHECK=true environment
    variable.

    Args:
        csv_data: DataFrame that was written to CSV
        snow_type: Type of snow data (SWE, HS, RoF)
        hru_code: HRU code for logging context

    Returns:
        True if consistent (or check disabled), False if
        inconsistencies found
    """
    tag = f"CONSISTENCY_CHECK [{snow_type}, HRU {hru_code}]"

    consistency_check = os.getenv("SAPPHIRE_CONSISTENCY_CHECK", "false").lower() == "true"
    if not consistency_check:
        return True

    if not SAPPHIRE_API_AVAILABLE:
        logger.warning("%s: sapphire-api-client not installed, skipping", tag)
        return True

    api_url = os.getenv("SAPPHIRE_API_URL", "http://localhost:8000")
    client = SapphirePreprocessingClient(base_url=api_url)

    # Get the date range from CSV data
    csv_data = csv_data.copy()
    csv_data["date"] = pd.to_datetime(csv_data["date"])

    # The write function filters to yesterday onward (including forecast);
    # use the same window
    today = pd.Timestamp.today().normalize()
    yesterday = today - pd.Timedelta(days=1)
    csv_recent = csv_data[csv_data["date"] >= yesterday].copy()

    if csv_recent.empty:
        logger.warning(
            "%s: No CSV rows for %s to %s, nothing to verify. CSV date range: %s to %s",
            tag,
            yesterday.date(),
            today.date(),
            csv_data["date"].min().date(),
            csv_data["date"].max().date(),
        )
        return True

    codes = csv_recent["code"].unique()
    csv_val_col = snow_type if snow_type in csv_recent.columns else None
    logger.info(
        "%s: Verifying API data for dates %s to %s, codes=%s, api_url=%s",
        tag,
        yesterday.date(),
        today.date(),
        list(codes),
        api_url,
    )
    if csv_val_col:
        for code in codes:
            csv_vals = csv_recent.loc[csv_recent["code"] == code, csv_val_col].tolist()
            logger.info("%s: CSV values for code=%s: %s", tag, code, csv_vals)

    # Read from API for each code
    all_api_data = []
    for code in codes:
        try:
            end_date = csv_recent["date"].max()
            api_df = client.read_snow(
                snow_type=snow_type.upper(),
                code=str(code),
                start_date=yesterday.strftime("%Y-%m-%d"),
                end_date=end_date.strftime("%Y-%m-%d"),
                limit=1000,
            )
            if api_df.empty:
                logger.warning(
                    "%s: API returned 0 rows for code=%s, date=%s", tag, code, today.date()
                )
            else:
                # Log actual values for cross-checking
                val_col = "value" if "value" in api_df.columns else None
                if val_col:
                    vals = api_df[val_col].tolist()
                    logger.info(
                        "%s: API returned %d rows for code=%s, values=%s",
                        tag,
                        len(api_df),
                        code,
                        vals,
                    )
                else:
                    logger.info(
                        "%s: API returned %d rows for code=%s, columns=%s",
                        tag,
                        len(api_df),
                        code,
                        list(api_df.columns),
                    )
                all_api_data.append(api_df)
        except Exception as e:
            logger.error("%s: Error reading from API for code=%s: %s", tag, code, e)
            return False

    if not all_api_data:
        # Diagnostic: try reading without date filter to see if ANY
        # data exists for this snow_type
        try:
            any_data = client.read_snow(snow_type=snow_type.upper(), limit=5)
            if any_data.empty:
                logger.warning(
                    "%s: FAILED - No data returned from API. "
                    "Diagnostic: API has NO %s data at all. "
                    "The write may have succeeded (count was returned) "
                    "but data may not be persisted. "
                    "Check the preprocessing API logs.",
                    tag,
                    snow_type.upper(),
                )
            else:
                dates_in_api = sorted(pd.to_datetime(any_data["date"]).dt.date.unique())
                codes_in_api = list(any_data["code"].unique())
                logger.warning(
                    "%s: FAILED - No data for %s to %s but API "
                    "has %s data for other dates: %s, codes: %s. "
                    "Possible date mismatch or write did not persist "
                    "recent records.",
                    tag,
                    yesterday.date(),
                    today.date(),
                    snow_type.upper(),
                    dates_in_api[:5],
                    codes_in_api[:5],
                )
        except Exception as e:
            logger.warning(
                "%s: FAILED - No data returned and diagnostic read also failed: %s", tag, e
            )
        return False

    # Merge and compare
    api_data = pd.concat(all_api_data, ignore_index=True)
    api_data["date"] = pd.to_datetime(api_data["date"])
    api_data["code"] = api_data["code"].astype(str)
    csv_recent["code"] = csv_recent["code"].astype(str)

    is_consistent = True

    # Compare row counts
    if len(api_data) != len(csv_recent):
        logger.warning(
            "%s: Row count mismatch - API: %d, CSV: %d", tag, len(api_data), len(csv_recent)
        )
        is_consistent = False

    # Merge on code and date
    merged = csv_recent.merge(
        api_data, on=["code", "date"], how="outer", suffixes=("_csv", "_api"), indicator=True
    )

    only_csv = merged[merged["_merge"] == "left_only"]
    only_api = merged[merged["_merge"] == "right_only"]

    if len(only_csv) > 0:
        logger.warning("%s: %d rows in CSV but not in API", tag, len(only_csv))
        is_consistent = False

    if len(only_api) > 0:
        logger.warning("%s: %d rows in API but not in CSV", tag, len(only_api))
        is_consistent = False

    # Compare value column
    both = merged[merged["_merge"] == "both"]
    if len(both) > 0:
        csv_val_col = snow_type if snow_type in csv_recent.columns else None
        if csv_val_col and "value" in api_data.columns:
            csv_values = both.get(f"{csv_val_col}_csv", both.get(csv_val_col))
            api_values = both.get("value_api", both.get("value"))

            if csv_values is not None and api_values is not None:
                csv_values = pd.to_numeric(csv_values, errors="coerce")
                api_values = pd.to_numeric(api_values, errors="coerce")
                diff = (csv_values - api_values).abs()
                mismatches = diff[diff > 0.01]

                if len(mismatches) > 0:
                    logger.warning(
                        "%s: %d value mismatches (max diff: %.4f)", tag, len(mismatches), diff.max()
                    )
                    is_consistent = False

    if is_consistent:
        logger.info("%s: PASSED - API matches CSV", tag)
        print(f"CONSISTENCY_CHECK: PASSED ({snow_type}, HRU {hru_code})")
    else:
        logger.error("%s: FAILED - inconsistencies found", tag)
        print(f"CONSISTENCY_CHECK: FAILED ({snow_type}, HRU {hru_code}) - see log for details")

    return is_consistent


def _assemble_snow_forecast_fallback(
    client, hru, variable, dg_path, existing_codes=None, reference_date=None
):
    """Assemble the recent operational snow window from per-issue-date
    snow-forecast calls (PREPG-025).

    Triggered only when `client.get_operational` fails with the "not
    available for date" response: that call is all-or-nothing from its
    `start_date` to the forecast horizon, so a single missing interior
    day voids its entire response. Each snow-forecast issuance instead
    covers a fixed `dg_utils.SNOW_FORECAST_WINDOW_DAYS`-day window
    forward from its issue date, so consecutive issuances overlap and a
    single absent issue date is covered by its neighbours.

    Overlap resolution: for each (target date, code), the value from
    the newest issue date that is not after that target date (shortest
    lead) is kept -- see the sort/drop_duplicates below. Rows with no
    usable value for `variable` are dropped per issuance, immediately
    after that issuance is parsed and before ANYTHING else -- including
    this function's own per-issuance conflicting-duplicate rejection,
    which only compares (date, code) and would otherwise misclassify a
    valid/blank pair for the same key as a conflict and discard both
    -- so a blank can never beat a real value from an older issuance
    (and, if every issuance is blank for a given date, the
    completeness check below fails honestly instead of accepting the
    blank). Completeness is validated before this function returns
    anything to the caller: an incomplete window returns None so the
    caller writes nothing. The required horizon is sized so that EVEN
    IF today's issuance is unpublished (routine early in the day) AND
    the immediately preceding issuance (yesterday's) is the one
    genuinely missing (the actual gap this fallback exists to
    tolerate), the issuance from two days ago alone can still satisfy
    it: `today + window - 3`, not `today + window - 1` or `- 2`. The
    returned window is also floored at yesterday: fetched issuances can
    reach back further than that (down to `today -
    SNOW_FORECAST_WINDOW_DAYS`), but rows older than yesterday are
    dropped before being returned so a forecast-derived value can never
    overwrite already-written history for an older date.

    Args:
        client: A `SapphireSnowModelClient` (or compatible) instance.
        hru: HRU code.
        variable: Snow variable, e.g. "SWE", "HS", "RoF".
        dg_path: Local directory to download issue-date files into.
        existing_codes: Set of codes already known for this
            HRU/variable (e.g. from the existing CSV), used to define
            the required coverage. Required: if None or empty, there is
            no trustworthy baseline for which codes must be present --
            a fresh file would otherwise validate itself against
            whatever codes happen to come back -- so the fallback
            refuses outright rather than assembling a window it cannot
            actually check for completeness.
        reference_date: Reference date ("today") the required window
            and issue-date candidates are computed relative to. If
            None, uses `pd.Timestamp.today()` (the Forecast Date Rule:
            callers/tests that need determinism pass this explicitly
            rather than relying on wall-clock time). A tz-aware value
            is normalised to naive (tzinfo dropped, calendar date and
            time-of-day kept as given) before use -- the snow-forecast
            endpoint's `date=YYYY-MM-DD` contract has no timezone
            concept, and comparing a tz-aware Timestamp against the
            tz-naive dates `transform_snow_data` parses would otherwise
            raise before any controlled return.

    Returns:
        A DataFrame shaped like `dg_utils.transform_snow_data`'s output
        (date, code, {variable}[, elevation bands]) covering the
        required window, or None if the required coverage could not be
        assembled (including: no existing_codes baseline was given; a
        fetch or read failure other than a confirmed absent issuance;
        any required (date, code) pair genuinely without a value).
    """
    if not existing_codes:
        logger.error(
            "  PREPG-025 fallback: no existing codes known for HRU %s, "
            "%s (fresh CSV) -- refusing to assemble a fallback window "
            "with no trustworthy baseline for which codes are "
            "required. Nothing written.",
            hru,
            variable,
        )
        return None

    window = dg_utils.SNOW_FORECAST_WINDOW_DAYS
    if reference_date is not None:
        today = pd.Timestamp(reference_date)
    else:
        today = pd.Timestamp.today()
    if today.tzinfo is not None:
        # Normalise to the endpoint's calendar-date contract: drop the
        # timezone rather than convert, so the caller's own wall-clock
        # date/time is what gets used, matching what pd.Timestamp.today()
        # (always naive) would give a non-tz-aware caller. Without this,
        # the `deduped["date"] >= required_start` floor comparison below
        # raises (tz-naive vs tz-aware) before any controlled return.
        today = today.tz_localize(None)
    today = today.normalize()

    # Required target window: yesterday (needed for the API's
    # operational write, which filters to date >= yesterday) through
    # the forecast horizon guaranteed even when BOTH today's issuance
    # is unpublished (routine) AND yesterday's issuance is the one
    # genuinely missing -- the two-days-ago issuance's own window ends
    # at today + window - 3. Requiring more (today + window - 2, or
    # - 1) would make completeness depend on an issuance that may not
    # exist precisely when the gap this fallback exists to tolerate
    # lands on yesterday.
    required_start = today - pd.Timedelta(days=1)
    required_end = today + pd.Timedelta(days=window - 3)
    required_dates = list(pd.date_range(required_start, required_end, freq="D"))

    # Issue dates to try: far enough back that every required target
    # date is reachable by at least one issuance's forward window, even
    # if the single most recent issue date is itself the one missing.
    issue_dates = [today - pd.Timedelta(days=d) for d in range(window, -1, -1)]

    fetched_frames = []
    for issue_date in issue_dates:
        issue_date_str = issue_date.strftime("%Y-%m-%d")
        try:
            outpath = dg_utils.fetch_snow_forecast_for_issue_date(
                client, hru, variable, issue_date_str, dg_path
            )
        except Exception as e:
            if dg_utils.is_snow_forecast_no_data_error(e):
                logger.info(
                    "  PREPG-025 fallback: no snow-forecast data for issue "
                    "date %s (HRU %s, %s) -- expected, relying on "
                    "neighbouring issue dates.",
                    issue_date_str,
                    hru,
                    variable,
                )
                continue
            # Anything other than a confirmed absent issuance (network,
            # auth, malformed-response, ...) is NOT the same as "this
            # issuance doesn't exist" -- treating it as skippable would
            # let an older, possibly stale, issuance silently stand in
            # for one that failed only to download, even though the
            # correct newer data genuinely exists. Abort instead of
            # guessing.
            logger.error(
                "  PREPG-025 fallback: could not fetch issue date %s (HRU "
                "%s, %s), aborting the fallback rather than silently "
                "relying on older issuances: %s",
                issue_date_str,
                hru,
                variable,
                dg_utils.redact_api_key(str(e)),
            )
            return None

        try:
            df_raw = pd.read_csv(outpath)
        except Exception as e:
            logger.error(
                "  PREPG-025 fallback: could not read downloaded file %s "
                "for issue date %s (HRU %s, %s), aborting the fallback: %s",
                outpath,
                issue_date_str,
                hru,
                variable,
                e,
            )
            return None

        df_issue = dg_utils.transform_snow_data(df_raw, variable)
        df_issue["date"] = pd.to_datetime(df_issue["date"])

        # Drop rows with no usable value for the requested variable,
        # per issuance, BEFORE the conflicting-duplicate check below.
        # Order matters: that check only looks at (date, code), not
        # the value, so a (date, code) key appearing twice within this
        # ONE issuance -- once valid, once blank -- would otherwise be
        # flagged as a "conflict" and BOTH rows dropped, discarding a
        # perfectly good value along with the blank instead of just
        # the blank. Filtering first means a valid/blank pair for the
        # same key collapses to the single valid row and is never
        # treated as a conflict at all. This still protects the
        # cross-issuance contract too: no blank row can reach
        # `combined` below, so an older, valid issuance's row is what
        # the newest-wins overlap resolution sees for that key, or --
        # if every issuance is blank for it -- completeness fails
        # honestly instead of accepting a blank (PREPG-025 review
        # fix H1; this ordering fix is a follow-up to it).
        df_issue = df_issue[df_issue[variable].notna()]

        # Reject conflicting duplicates within this single issuance
        # before it joins any other frame. An exact duplicate row (same
        # date, code, and value) is harmless and collapsed here; two
        # DIFFERENT values for the same (date, code) from the SAME
        # issuance are a data-integrity problem that must not be
        # resolved arbitrarily by whichever way pandas' stable sort
        # happens to break the tie later -- drop both rather than guess.
        df_issue = df_issue.drop_duplicates()
        conflict_mask = df_issue.duplicated(subset=["date", "code"], keep=False)
        if conflict_mask.any():
            conflicting_keys = sorted(
                set(
                    zip(
                        df_issue.loc[conflict_mask, "date"],
                        df_issue.loc[conflict_mask, "code"],
                        strict=False,
                    )
                )
            )
            logger.warning(
                "  PREPG-025 fallback: issue date %s (HRU %s, %s) has "
                "conflicting duplicate values for %d (date, code) pair(s); "
                "dropping them from this issuance instead of resolving "
                "arbitrarily: %s",
                issue_date_str,
                hru,
                variable,
                len(conflicting_keys),
                [(d.date(), c) for d, c in conflicting_keys],
            )
            df_issue = df_issue[~conflict_mask]

        df_issue["_issue_date"] = issue_date

        # Enforce the invariant overlap resolution below depends on:
        # every returned target date must be on or after its own
        # issue date. A well-formed snow-forecast response satisfies
        # this by construction (issue_date .. issue_date + window - 1),
        # but nothing upstream guarantees it -- a malformed response
        # containing a date before its own issue date would otherwise
        # sort in AFTER a correct, earlier-issued row for that same
        # target date, be picked by "keep last" as if it had a
        # non-negative lead, pass completeness, and be written. Drop
        # such rows here rather than silently trusting the response.
        invalid_mask = df_issue["date"] < df_issue["_issue_date"]
        if invalid_mask.any():
            example_target_date = df_issue.loc[invalid_mask, "date"].iloc[0]
            logger.warning(
                "  PREPG-025 fallback: issue date %s (HRU %s, %s) "
                "returned %d row(s) dated before their own issue date "
                "(e.g. target date %s) -- a malformed response; "
                "dropping them rather than letting a negative-lead row "
                "win overlap resolution.",
                issue_date_str,
                hru,
                variable,
                int(invalid_mask.sum()),
                example_target_date.date(),
            )
            df_issue = df_issue[~invalid_mask]

        fetched_frames.append(df_issue)

    if not fetched_frames:
        logger.error(
            "  PREPG-025 fallback: no snow-forecast issue dates returned "
            "data for HRU %s, %s; cannot assemble a fallback window.",
            hru,
            variable,
        )
        return None

    combined = pd.concat(fetched_frames, ignore_index=True)

    # Deterministic overlap resolution. date >= _issue_date is ENFORCED
    # above (per issuance, right after tagging), not merely assumed --
    # so "newest issuance not after that target date" is therefore
    # just "largest _issue_date" within each (date, code) group.
    # Sorting ascending by issue date and keeping the LAST duplicate
    # per (date, code) picks exactly that (shortest lead). This
    # happens before any of these rows join the existing date/code-only
    # merge downstream.
    combined = combined.sort_values(by=["date", "code", "_issue_date"])
    deduped = combined.drop_duplicates(subset=["date", "code"], keep="last")

    # Floor at required_start (yesterday). Candidate issue dates reach
    # back to `today - window`, so `deduped` can contain rows older
    # than the required window -- e.g. today-10 .. today-2 -- purely as
    # a side effect of how far back issuances were tried to guarantee
    # overlap. Those are forecast-derived values for dates that already
    # have real (or previously substituted) history in the existing
    # CSV; downstream, fallback rows are concatenated after the
    # existing CSV and win drop_duplicates(keep="last"), so an
    # unfiltered row here would silently overwrite that history with a
    # stale same-day forecast. No upper cap: forward forecast dates are
    # legitimate and the primary get_operational path writes them too,
    # so they cannot overwrite history the same way.
    deduped = deduped[deduped["date"] >= required_start]

    # Log every substitution: HRU, variable, target date, source issue
    # date and lead.
    for _, row in deduped.iterrows():
        lead_days = (row["date"] - row["_issue_date"]).days
        logger.info(
            "  PREPG-025 fallback substitution: HRU %s, %s, code %s, "
            "target date %s <- issue date %s (lead %d day(s))",
            hru,
            variable,
            row["code"],
            row["date"].date(),
            row["_issue_date"].date(),
            lead_days,
        )

    # Validate completeness BEFORE this data reaches the write path. A
    # non-empty but partial window must not count as success.
    # existing_codes is guaranteed non-empty here (the early guard
    # above refuses the fallback otherwise), so it -- not whatever
    # codes happen to be in `deduped` -- is the required set.
    required_codes = sorted(existing_codes)
    have_pairs = set(zip(deduped["date"], deduped["code"], strict=False))
    missing_pairs = [
        (d, c) for d in required_dates for c in required_codes if (d, c) not in have_pairs
    ]
    if missing_pairs:
        preview = ", ".join(f"({d.date()}, {c})" for d, c in missing_pairs[:10])
        more = f" (+{len(missing_pairs) - 10} more)" if len(missing_pairs) > 10 else ""
        logger.error(
            "  PREPG-025 fallback: incomplete window for HRU %s, %s -- "
            "%d required (date, code) pairs missing: %s%s. Writing nothing.",
            hru,
            variable,
            len(missing_pairs),
            preview,
            more,
        )
        return None

    return deduped.drop(columns=["_issue_date"])


def get_snow_data_operational(client, hru, variable, date, dg_path, save_path, forecast_date=None):
    """
    Get snow data for a given HRU and variable from the Sapphire Data
    Gateway.

    The snow data is transformed into a file with format:
    |date|variable|code|name|

    Variables can be SWE, HS, RoF. The code is the unique basin
    identifier, and the name can be code_numhru for shapefiles with
    different elevation bands.

    This file is saved to save_path/variable/HRU_variable.csv. If the
    file already exists, new data is appended and duplicates are removed
    (keeping the latest value).
    """
    logger.info("Processing snow data: HRU %s, variable %s", hru, variable)
    print(f"Processing snow: HRU {hru}, {variable}")

    file_path = os.path.join(save_path, variable, f"{hru}_{variable}.csv")
    # Check if the file already exists
    if os.path.exists(file_path):
        try:
            old_dataframe = pd.read_csv(file_path)
            old_dataframe["date"] = pd.to_datetime(old_dataframe["date"])
            old_dataframe["code"] = old_dataframe["code"].astype(str)
            old_dataframe = old_dataframe.sort_values(by=["date", "code"])
            logger.info(
                "  Existing CSV: %d rows, dates %s to %s",
                len(old_dataframe),
                old_dataframe["date"].min().date(),
                old_dataframe["date"].max().date(),
            )
        except Exception as e:
            logger.error("Error reading file %s: %s", file_path, e)
            return False
    else:
        old_dataframe = pd.DataFrame()
        logger.info("  No existing CSV, starting fresh")

    # PREPG-025 review fix (M2): the fallback path below computes its
    # own "today" inside _assemble_snow_forecast_fallback and, until
    # this fix, write_snow_to_api independently computed its own
    # "today" again later (dg_utils.py, near the top of that
    # function). A clock rollover between the two reads could shift
    # which dates each considers "yesterday", silently dropping a row
    # that passed the assembler's completeness check from the API
    # write while it still reaches the CSV. Captured once, here, and
    # threaded through both calls below; stays None (write_snow_to_api
    # reads its own wall-clock "today", unchanged) on the happy path,
    # which has no assembler call to be inconsistent with.
    api_reference_date = None

    if isinstance(client, RecapGateway):
        api_reference_date = pd.Timestamp(forecast_date)
        try:
            df_transformed = client.operational_snow(
                hru, variable, pd.Timestamp(date).date(), api_reference_date.date()
            )
        except RecapForcingError as exc:
            logger.error("Error getting Recap snow for HRU %s, %s: %s", hru, variable, exc)
            return False
        if not old_dataframe.empty:
            old_dataframe = old_dataframe.loc[old_dataframe.date.le(df_transformed.date.max())]
    else:
        # Fetch from Data Gateway
        try:
            outpath = client.get_operational(
                hru_code=hru, date=date, parameter=variable, directory=dg_path
            )
        except Exception as e:
            if not dg_utils.is_snow_operational_gap_error(e):
                logger.error(
                    "Error getting snow data from Data Gateway for HRU %s, %s: %s",
                    hru,
                    variable,
                    dg_utils.redact_api_key(str(e)),
                )
                return False

            # PREPG-025: get_operational is all-or-nothing from its
            # start_date to the forecast horizon, so a single missing
            # interior day voids the entire response. Fall back to
            # assembling the recent window from per-issue-date
            # snow-forecast calls, whose overlapping windows cover a
            # single absent issue date.
            logger.warning(
                "Operational snow data gap for HRU %s, %s: %s. Falling back "
                "to per-issue-date snow-forecast assembly (PREPG-025).",
                hru,
                variable,
                dg_utils.redact_api_key(str(e)),
            )
            existing_codes = (
                set(old_dataframe["code"].astype(str)) if not old_dataframe.empty else None
            )
            api_reference_date = pd.Timestamp.today()
            df_transformed = _assemble_snow_forecast_fallback(
                client,
                hru,
                variable,
                dg_path,
                existing_codes=existing_codes,
                reference_date=api_reference_date,
            )
            if df_transformed is None:
                logger.error(
                    "Fallback snow-forecast assembly could not cover the "
                    "required window for HRU %s, %s; nothing written.",
                    hru,
                    variable,
                )
                return False
        else:
            # Read the downloaded data
            try:
                df = pd.read_csv(outpath)
            except Exception as e:
                logger.error("Error reading downloaded file %s: %s", outpath, e)
                return False

            # Transform the data
            df_transformed = dg_utils.transform_snow_data(df, variable)
            df_transformed["date"] = pd.to_datetime(df_transformed["date"])

    logger.info(
        "  Data Gateway returned %d rows, dates %s to %s",
        len(df_transformed),
        df_transformed["date"].min().date(),
        df_transformed["date"].max().date(),
    )

    logger.debug("Head of transformed data:\n%s", df_transformed.head())

    # Sort the data by date and code
    df_transformed = df_transformed.sort_values(by=["date", "code"])

    df_combined = pd.concat([old_dataframe, df_transformed], ignore_index=True)
    # Remove duplicates and keep the last value
    df_combined = df_combined.drop_duplicates(subset=["date", "code"], keep="last")

    # Sort the data by date and code
    df_combined = df_combined.sort_values(by=["date", "code"])

    # Round data to 2 decimal places
    df_combined = df_combined.round(2)

    logger.info(
        "  Combined CSV: %d rows, dates %s to %s",
        len(df_combined),
        df_combined["date"].min().date(),
        df_combined["date"].max().date(),
    )

    # Save the data to the file
    try:
        df_combined.to_csv(file_path, index=False)
    except Exception as e:
        logger.error("Error saving file %s: %s", file_path, e)
        return False

    # Write to SAPPHIRE API (if enabled)
    try:
        sync_mode = os.getenv("SAPPHIRE_SYNC_MODE", "operational").lower()
        # Maintenance and initial sync use the merged history to repair gaps
        # in the API. Operational Recap sync uses freshly fetched values.
        publish_data = (
            df_transformed
            if isinstance(client, RecapGateway) and sync_mode not in {"maintenance", "initial"}
            else df_combined
        )
        written = dg_utils.write_snow_to_api(
            publish_data, variable, hru, reference_date=api_reference_date
        )
        # Run consistency check only if data was actually written
        if written:
            _check_snow_consistency(df_combined, variable, hru)
    except dg_utils.SnowPreservationReadError:
        # PREPG-020: a failed preservation read must abort this run,
        # not be logged and swallowed as a non-fatal API error. This
        # is currently redundant with SnowPreservationReadError not
        # deriving from SapphireAPIError (so the except below would
        # not catch it anyway) — it is here so that guarantee is
        # encoded in our own code, not left resting on a third-party
        # exception hierarchy that could change.
        raise
    except SapphireAPIError as e:
        logger.error("Error writing snow data to API (HRU %s, %s): %s", hru, variable, e)
        # PREPG-026: the CSV is still written, so no data is lost -- only
        # unpublished. But the API delivery genuinely failed, so this task
        # must report failure so PREPG-009's aggregate turns it into a
        # non-zero exit instead of silently reporting success.
        return False

    return True


def main(forecast_date=None):
    # --------------------------------------------------------------------
    # SETUP ENVIRONMENT
    # --------------------------------------------------------------------

    # Specify the path to the .env file
    # Loads the environment variables from the .env file
    sl.load_environment()

    # Test if an API key is available and exit the program if it isn't
    if not os.getenv("ieasyhydroforecast_API_KEY_GATEAWAY"):
        logger.warning(
            "No API key for the data gateway found. Exiting program.\nMachine learning or conceptual models will not be run."
        )
        sys.exit(1)
    else:
        API_KEY = os.getenv("ieasyhydroforecast_API_KEY_GATEAWAY")

    recap = use_recap_gateway()
    API_HOST = os.getenv("SAPPHIRE_DG_HOST")

    intermediate_data_path = os.getenv("ieasyforecast_intermediate_data_path")
    # output_path for the data from the data gateaway
    OUTPUT_PATH_DG = os.path.join(
        intermediate_data_path, os.getenv("ieasyhydroforecast_OUTPUT_PATH_DG")
    )
    # Test if the output path exists and create it if it doesn't
    if not os.path.exists(OUTPUT_PATH_DG):
        os.makedirs(OUTPUT_PATH_DG, exist_ok=True)

    snow_data_path = os.getenv("ieasyhydroforecast_OUTPUT_PATH_SNOW")
    # OUTPUT_PATH for snow data
    OUTPUT_PATH_SNOW = os.path.join(intermediate_data_path, snow_data_path)
    # Test if the output path exists and create it if it doesn't
    if not os.path.exists(OUTPUT_PATH_SNOW):
        os.makedirs(OUTPUT_PATH_SNOW, exist_ok=True)

    # Get the HRUs for the snow data
    SNOW_HRUS = os.getenv("ieasyhydroforecast_HRU_SNOW_DATA")
    SNOW_HRUS = [x.strip() for x in SNOW_HRUS.split(",")]

    # Get the snow vars
    SNOW_VARS = os.getenv("ieasyhydroforecast_SNOW_VARS")
    SNOW_VARS = SNOW_VARS.split(",")
    if recap:
        SNOW_VARS = recap_snow_variables(SNOW_VARS)

    logger.info("Snow data configuration:")
    logger.info("  HRUs: %s", SNOW_HRUS)
    logger.info("  Variables: %s", SNOW_VARS)
    logger.info("  Output path (DG): %s", OUTPUT_PATH_DG)
    logger.info("  Output path (snow): %s", OUTPUT_PATH_SNOW)

    # Ensure variable directories exist
    for snow_var in SNOW_VARS:
        snow_var_dir = os.path.join(OUTPUT_PATH_SNOW, snow_var)
        if not os.path.exists(snow_var_dir):
            os.makedirs(snow_var_dir, exist_ok=True)
            logger.info("  Created directory: %s", snow_var_dir)

    client = (
        RecapGateway(API_KEY)
        if recap
        else snow_model.SapphireSnowModelClient(api_key=API_KEY, host=API_HOST)
    )
    logger.info("Snow gateway provider: %s", "Recap" if recap else "legacy")
    forecast_date = forecast_date or datetime.today().date()
    today = forecast_date.isoformat()
    # The Recap elevation-band export is subdaily. Request the recent window
    # for operational publication and merge it into the stored snow history.
    start_date = (forecast_date - timedelta(days=30 if recap else 365)).isoformat()
    options = {"forecast_date": forecast_date} if recap else {}
    logger.info("Date range: %s to %s", start_date, today)

    total = len(SNOW_HRUS) * len(SNOW_VARS)
    count = 0
    # PREPG-009: track failed tasks (HRU/variable) alongside the loop's
    # existing per-task error log, so the completion line can report
    # succeeded/failed counts instead of merely tasks attempted, and the
    # process can exit non-zero when any task failed.
    failed_tasks = []
    # Iterate through the HRUs and get the snow data
    for hru in SNOW_HRUS:
        for snow_var in SNOW_VARS:
            count += 1
            logger.info("--- [%d/%d] HRU %s, %s ---", count, total, hru, snow_var)
            success = get_snow_data_operational(
                client=client,
                hru=hru,
                variable=snow_var,
                date=start_date,
                dg_path=OUTPUT_PATH_DG,
                save_path=OUTPUT_PATH_SNOW,
                **options,
            )
            if not success:
                logger.error("Failed to get snow data for HRU %s, %s", hru, snow_var)
                failed_tasks.append(f"{hru}/{snow_var}")

    succeeded = total - len(failed_tasks)
    logger.info("Snow data processing complete: %d/%d succeeded", succeeded, total)
    if failed_tasks:
        logger.error(
            "Snow data processing had %d failed task(s): %s",
            len(failed_tasks),
            ", ".join(failed_tasks),
        )
        # PREPG-009: a single non-zero aggregate for any failed task
        # (decided 2026-09-04; no graded codes -- see the issue file).
        # main()'s return value alone is not enough to fail the process
        # since __main__ used to discard it; the __main__ block below
        # now propagates this via sys.exit().
        return 1

    return 0


if __name__ == "__main__":
    # Run the main function and propagate its status as the real
    # process exit code (PREPG-009). `main()`'s return value used to be
    # discarded here, so a fully-failed run could still exit 0.
    sys.exit(main())
