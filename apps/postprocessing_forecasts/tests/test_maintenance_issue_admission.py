"""Scheduled maintenance can protect an exact issue while refreshing other dates."""

from datetime import date

import pandas as pd
import postprocessing_maintenance as maintenance
import pytest
from src import api_writer, data_reader, file_writer

PROTECTED = "2026-03-10"
ORDINARY = "2026-03-05"
SUPERSEDED = "2025-03-10"
EXCLUDED_ISSUES = "SAPPHIRE_RECAP_MAINTENANCE_EXCLUDED_ISSUES"


def _forecasts():
    return pd.DataFrame(
        {
            "date": pd.to_datetime([ORDINARY, PROTECTED]),
            "code": ["91001", "91002"],
            "model_short": ["TFT", "TFT"],
            "pentad_in_year": [14, 15],
            "pentad_in_month": [2, 3],
            "forecasted_discharge": [8.0, 9.0],
            "q05": [6.0, 7.0],
            "q25": [7.0, 8.0],
            "q75": [9.0, 10.0],
            "q95": [10.0, 11.0],
        }
    )


def _iso_dates(frame):
    return set(pd.to_datetime(frame["date"]).dt.strftime("%Y-%m-%d"))


@pytest.mark.parametrize("protect", [False, True])
def test_maintenance_admission_filters_both_api_writes_and_does_not_seed_csv(
    tmp_path, monkeypatch, protect
):
    config = maintenance.PENTAD
    monkeypatch.setenv("ieasyforecast_intermediate_data_path", str(tmp_path))
    monkeypatch.setenv(config.combined_csv_env, "combined.csv")
    monkeypatch.setenv("SAPPHIRE_CONSISTENCY_CHECK", "false")
    if protect:
        monkeypatch.setenv(EXCLUDED_ISSUES, PROTECTED)
    else:
        monkeypatch.delenv(EXCLUDED_ISSUES, raising=False)

    modelled = _forecasts()
    historic = modelled.iloc[[1]].assign(date=pd.Timestamp(SUPERSEDED))
    combined = pd.concat([modelled.assign(q05=float("nan")), historic], ignore_index=True)
    monkeypatch.setattr(
        data_reader, "read_combined_forecasts", lambda *args, **kwargs: combined.copy()
    )
    expected_dates = {ORDINARY} if protect else {ORDINARY, PROTECTED}
    expected_codes = {"91001"} if protect else {"91001", "91002"}
    queried = []

    def read_modelled(horizon, dates, *, codes):
        assert horizon == "pentad"
        queried.append(({pd.Timestamp(day).date().isoformat() for day in dates}, set(codes)))
        return modelled.copy(), pd.DataFrame()

    monkeypatch.setattr(data_reader, "read_individual_model_forecasts_for_dates", read_modelled)
    monkeypatch.setattr(data_reader, "read_skill_metrics", lambda *args, **kwargs: pd.DataFrame())
    monkeypatch.setattr(maintenance.pt, "log_most_recent_forecasts", lambda *args: None)
    monkeypatch.setattr(api_writer, "SAPPHIRE_API_AVAILABLE", True)
    writes = []

    def write(frame, horizon):
        assert horizon == "pentad"
        writes.append(_iso_dates(frame))
        return len(writes) > 1

    monkeypatch.setattr(api_writer, "_write_combined_forecast_to_api", write)
    errors = []
    maintenance._fill_gaps_for_horizon(config, 2, errors, codes=["91001", "91002"])

    assert not errors
    assert queried == [(expected_dates, expected_codes)]
    assert writes == [expected_dates, expected_dates]
    for name in ("combined.csv", "combined_latest.csv"):
        saved = pd.read_csv(tmp_path / name)
        expected_csv = {ORDINARY} if protect else {ORDINARY, PROTECTED}
        if name == "combined.csv":
            expected_csv.add(SUPERSEDED)
        assert _iso_dates(saved) == expected_csv


@pytest.mark.parametrize("has_previous_latest", [False, True])
def test_maintenance_csvs_preserve_only_their_own_reserved_rows(
    tmp_path, monkeypatch, caplog, has_previous_latest
):
    config = maintenance.PENTAD
    monkeypatch.setenv("ieasyforecast_intermediate_data_path", str(tmp_path))
    monkeypatch.setenv(config.combined_csv_env, "combined.csv")
    monkeypatch.setenv("SAPPHIRE_CONSISTENCY_CHECK", "true")
    monkeypatch.setattr(api_writer, "SAPPHIRE_API_AVAILABLE", True)
    caplog.set_level("INFO", logger=file_writer.__name__)
    simulated = _forecasts()
    superseded = simulated.iloc[[1]].assign(date=pd.Timestamp(SUPERSEDED))
    simulated = pd.concat([simulated, superseded], ignore_index=True)

    def previous_rows(discharge, protected_date):
        ordinary, reserved = _forecasts().astype(str).to_dict("records")
        ordinary["forecasted_discharge"] = "99.00000"
        reserved.update(date=protected_date, forecasted_discharge=discharge)
        return pd.DataFrame(
            [
                ordinary,
                reserved,
                dict(reserved, code="0091003", forecasted_discharge="001.20000", q05="NA"),
            ]
        )

    combined = previous_rows("008.0123000", PROTECTED)
    combined.to_csv(tmp_path / "combined.csv", index=False)
    latest = previous_rows("007.0530000", f"{PROTECTED} 00:00:00")
    if has_previous_latest:
        latest.to_csv(tmp_path / "combined_latest.csv", index=False)

    writes = []

    def write(frame, horizon):
        assert horizon == "pentad"
        writes.append(frame.copy())
        return True

    monkeypatch.setattr(api_writer, "_write_combined_forecast_to_api", write)
    file_writer.save_maintenance_forecast_data(
        config, simulated, frozenset({date.fromisoformat(PROTECTED)})
    )

    for name, previous in [("combined.csv", combined), ("combined_latest.csv", latest)]:
        saved = pd.read_csv(tmp_path / name, dtype=str, keep_default_na=False)
        ordinary = saved.loc[saved["date"].eq(ORDINARY)]
        assert ordinary["forecasted_discharge"].tolist() == ["8.0"]
        reserved = saved.loc[saved["date"].str.startswith(PROTECTED)].reset_index(drop=True)
        if name == "combined_latest.csv" and not has_previous_latest:
            assert reserved.empty
        else:
            pd.testing.assert_frame_equal(reserved, previous.iloc[1:].reset_index(drop=True))
    assert len(writes) == 1
    assert _iso_dates(writes[0]) == {ORDINARY}
    assert writes[0]["forecasted_discharge"].tolist() == [8.0]
    count = 3 if has_previous_latest else 1
    assert f"CONSISTENCY CHECK PASSED: Verified {count} latest maintenance CSV rows" in caplog.text


def test_ordinary_save_ignores_maintenance_only_scope(tmp_path, monkeypatch):
    config = maintenance.PENTAD
    monkeypatch.setenv(EXCLUDED_ISSUES, PROTECTED)
    monkeypatch.setenv("ieasyforecast_intermediate_data_path", str(tmp_path))
    monkeypatch.setenv(config.combined_csv_env, "combined.csv")
    monkeypatch.setattr(api_writer, "SAPPHIRE_API_AVAILABLE", True)
    writes = []

    def write(frame, horizon):
        writes.append(_iso_dates(frame))
        return True

    monkeypatch.setattr(api_writer, "_write_combined_forecast_to_api", write)
    file_writer.save_forecast_data(config, _forecasts(), write_csv=False, require_api=True)
    assert writes == [{ORDINARY, PROTECTED}]
    assert not list(tmp_path.iterdir())
