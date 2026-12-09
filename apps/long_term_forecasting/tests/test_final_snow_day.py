from unittest.mock import Mock

import data_interface
import pandas as pd
import pytest
from data_interface import DataInterface, DataInterfaceDB

ISSUE = pd.Timestamp("2024-12-26")
DAYS = pd.date_range(ISSUE + pd.Timedelta(days=1), periods=11, freq="D")
LAST_DAY = DAYS[9]


def _forcing(dates=DAYS):
    return pd.DataFrame({"date": dates, "code": 1, "T": 2.0})


@pytest.mark.parametrize("backend", ["api", "csv"])
def test_final_snow_day_is_filled_in_forecast_inputs(backend, tmp_path, monkeypatch):
    monkeypatch.setattr(data_interface, "get_today", lambda: ISSUE)
    monkeypatch.setenv("ieasyhydroforecast_HRU_SNOW_DATA", "fixture")
    monkeypatch.setenv("ieasyhydroforecast_fixture_has_elevation_bands", "true")
    monkeypatch.setenv("ieasyhydroforecast_SNOW_VARS", "RoF")
    snow = pd.DataFrame({"date": DAYS[:10], "code": 1, "ROF": 2.0, "ROF_1": 3.0, "ROF_2": 4.0})
    snow.loc[9, ["ROF", "ROF_2"]] = float("nan")
    snow.loc[9, "ROF_1"] = 8.0
    snow.loc[3, "ROF_2"] = float("nan")

    if backend == "api":
        api_snow = snow.rename(columns={"ROF": "value", "ROF_1": "value1", "ROF_2": "value2"})
        client = Mock()
        client.read_snow.side_effect = [api_snow, api_snow.iloc[:0]]
        interface = DataInterfaceDB.__new__(DataInterfaceDB)
        interface.station_codes = None
        interface.client = client
    else:
        csv = tmp_path / "RoF" / "fixture_RoF.csv"
        csv.parent.mkdir()
        snow.rename(columns={"ROF": "RoF"}).assign(norm=12.0).to_csv(csv, index=False)
        interface = DataInterface.__new__(DataInterface)
        interface.PATH_SNOW_DATA = tmp_path

    base = _forcing()
    result = interface.extend_base_data_with_snow(base, ["fixture"], ["RoF"], forecast_date=ISSUE)
    merged = result["temporal_data"].set_index("date")
    assert merged.loc[LAST_DAY, ["ROF", "ROF_1"]].tolist() == [2.0, 8.0]
    assert pd.isna(merged.loc[LAST_DAY, "ROF_2"])
    assert pd.isna(merged.loc[DAYS[-1], "ROF"])
    assert result["offset_date_snow"] == -10
    pd.testing.assert_frame_equal(base, _forcing())
    if backend == "api":
        client.write_snow.assert_not_called()
    else:
        assert merged.loc[LAST_DAY, "norm"] == 12.0
        assert pd.isna(pd.read_csv(csv).iloc[-1]["RoF"])


@pytest.mark.parametrize(
    "scenario", ["two missing", "interior hole", "later data", "short calendar"]
)
def test_snow_fallback_needs_only_the_final_day_missing(scenario, monkeypatch):
    monkeypatch.setattr(data_interface, "get_today", lambda: ISSUE)
    available, base = DAYS[:9], _forcing()
    if scenario == "two missing":
        available = DAYS[:8]
    elif scenario == "interior hole":
        available = available.delete(3)
    elif scenario == "later data":
        available = available.append(DAYS[-1:])
    elif scenario == "short calendar":
        base = _forcing(DAYS[:9])
    snow = pd.DataFrame({"date": available, "code": 1, "SWE": 5.0})
    interface = DataInterfaceDB.__new__(DataInterfaceDB)
    monkeypatch.setattr(interface, "load_snow_data", lambda **kwargs: (snow, available.max()))

    result = interface.extend_base_data_with_snow(base, ["fixture"], ["SWE"], forecast_date=ISSUE)

    expected = base.merge(snow, on=["date", "code"], how="left")
    pd.testing.assert_frame_equal(result["temporal_data"], expected)


@pytest.mark.parametrize("enabled", [True, False])
def test_operational_runner_uses_snow_fallback_by_default(enabled, monkeypatch):
    import run_forecast as runner

    monkeypatch.setattr(data_interface, "get_today", lambda: ISSUE)
    monkeypatch.delenv("SAPPHIRE_LT_IMPUTE_LAST_SNOW_DAY", raising=False)
    if not enabled:
        monkeypatch.setenv("SAPPHIRE_LT_IMPUTE_LAST_SNOW_DAY", "false")

    snow = pd.DataFrame({"date": DAYS[:9], "code": 1, "SWE": 6.0})
    interface = DataInterfaceDB.__new__(DataInterfaceDB)
    monkeypatch.setattr(interface, "load_snow_data", lambda **kwargs: (snow, DAYS[8]))

    config = Mock()
    config.all_paths = {"Example": "synthetic/models/Example"}
    config.get_model_specific_config.return_value = {
        "general_config": {"model_type": "synthetic"},
        "path_config": {"snow_HRUs": ["fixture"], "snow_variables": ["SWE"]},
    }
    config.get_model_dependencies.return_value = {}
    config.get_data_dependencies.return_value = {"SnowMapper": 0}

    model = Mock()
    model.predict_operational.return_value = pd.DataFrame({"Q_Example": [2.0]})
    create_model = Mock(return_value=model)
    monkeypatch.setattr(runner, "create_model_instance", create_model)
    monkeypatch.setattr(runner, "post_process_lt_forecast", lambda **kwargs: kwargs["raw_forecast"])

    assert runner.run_single_model(
        data_interface=interface,
        forecast_configs=config,
        model_name="Example",
        temporal_data=_forcing(),
        static_data=pd.DataFrame(),
        offset_base=0,
        offset_discharge=0,
        forecast_writer=Mock(return_value=True),
        issue_date=ISSUE,
    )
    final_swe = create_model.call_args.kwargs["data"].set_index("date").at[LAST_DAY, "SWE"]
    if enabled:
        assert final_swe == 6.0
    else:
        assert pd.isna(final_swe)
