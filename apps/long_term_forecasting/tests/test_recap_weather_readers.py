"""Verify LT materializes actual API and CSV weather under the shared lease."""

import fcntl
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import data_interface
import pandas as pd
import pytest
from recap_weather_state import (
    RecapWeatherState,
    WeatherGeneration,
    WeatherNotReady,
    WeatherReadRequest,
    api_weather_backend,
    csv_weather_backend,
)

ISSUE = date(2026, 12, 10)
FIRST = ISSUE - timedelta(days=1)
LAST = ISSUE + timedelta(days=11)
DATES = pd.date_range(FIRST, LAST)
URL = "http://api.example.test:8000"
API_BACKEND = api_weather_backend(URL)


@pytest.fixture
def state(tmp_path, monkeypatch):
    monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", "recap")
    monkeypatch.setenv("ieasyforecast_intermediate_data_path", str(tmp_path))
    monkeypatch.setattr(data_interface, "get_today", lambda: pd.Timestamp(ISSUE))
    return RecapWeatherState(tmp_path)


def _publish(state, *, backend=API_BACKEND, pending=False):
    generation = WeatherGeneration(
        ISSUE,
        datetime(2026, 12, 10, tzinfo=UTC),
        FIRST,
        LAST,
        frozenset({"weather"}),
        f"{backend}.gen-1",
    )
    with state.writer() as writer:
        writer.begin(generation)
        if not pending:
            writer.publish(generation)


def _assert_reader_lease(state):
    with state._lock_path.open("a+b") as contender:
        with pytest.raises(BlockingIOError):
            fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)


def _discharge():
    return pd.DataFrame({"date": [pd.Timestamp(ISSUE)], "code": [42], "discharge": [1.0]})


def _db(monkeypatch, read_meteo):
    interface = data_interface.DataInterfaceDB.__new__(data_interface.DataInterfaceDB)
    interface.station_codes = ["42"]
    interface.client = SimpleNamespace(read_meteo=read_meteo, base_url=URL)
    monkeypatch.setattr(interface, "get_runoff_data", lambda **kwargs: _discharge())
    monkeypatch.setattr(interface, "_prepare_static_data", pd.DataFrame)
    monkeypatch.setattr(interface, "_clean_data", lambda frame: frame)
    return interface


def test_database_weather_reads_hold_the_same_shared_lease(state, monkeypatch):
    _publish(state)
    monkeypatch.setenv("SAPPHIRE_API_ENABLED", "false")
    calls = []

    def read_meteo(meteo_type, *, skip, code, **kwargs):
        _assert_reader_lease(state)
        if skip:
            return pd.DataFrame()
        calls.append(meteo_type)
        return pd.DataFrame({"date": DATES, "code": code, "value": 2.0})

    interface = _db(monkeypatch, read_meteo)
    result = interface.get_base_data("hru", recap_weather=WeatherReadRequest(ISSUE, FIRST, LAST))

    assert calls == ["P", "T"]
    assert result["temporal_data"][["P", "T"]].eq(2.0).all(axis=None)


def test_pending_or_wrong_issue_stops_before_database_weather_reads(state, monkeypatch):
    _publish(state, pending=True)

    def unreadable(**kwargs):
        pytest.fail("A refusing reader must not fetch weather")

    interface = _db(monkeypatch, unreadable)
    request = WeatherReadRequest(ISSUE, FIRST, LAST)
    with pytest.raises(WeatherNotReady):
        interface.get_base_data("hru", recap_weather=request)

    monkeypatch.setattr(
        data_interface, "get_today", lambda: pd.Timestamp(ISSUE) + pd.Timedelta(days=1)
    )
    with pytest.raises(ValueError, match="does not match the forecast issue"):
        interface.get_base_data("hru", recap_weather=request)


@pytest.mark.parametrize("short_operational", [False, True])
def test_csv_fences_reanalysis_and_operational_and_checks_real_coverage(
    state, monkeypatch, short_operational
):
    intermediate = state._lock_path.parent.parent
    interface = data_interface.DataInterface.__new__(data_interface.DataInterface)
    interface.PATH_ERA5_REANALYSIS = "hindcast"
    interface.PATH_OPERATIONAL_CONTROL_MEMBER = str(intermediate / "operational")
    _publish(
        state, backend=csv_weather_backend(intermediate, interface.PATH_OPERATIONAL_CONTROL_MEMBER)
    )
    interface.PATH_TO_PAST_DISCHARGE = "discharge.csv"
    monkeypatch.setattr(interface, "_prepare_static_data", pd.DataFrame)
    monkeypatch.setattr(interface, "_clean_data", lambda frame: frame)
    calls = []

    def read_csv(path, **kwargs):
        if path == "discharge.csv":
            return _discharge()
        _assert_reader_lease(state)
        calls.append(path)
        name = Path(path).name
        variable = name.split("_")[1]
        dates = DATES[:-1] if short_operational and name.endswith("T_control_member.csv") else DATES
        return pd.DataFrame({"date": dates, "code": 42, variable: 2.0})

    monkeypatch.setattr(data_interface.pd, "read_csv", read_csv)
    request = WeatherReadRequest(ISSUE, FIRST, LAST, (42,))
    if short_operational:
        with pytest.raises(ValueError, match="required paired input coverage"):
            interface.get_base_data("hru", recap_weather=request)
    else:
        result = interface.get_base_data("hru", recap_weather=request)
        assert result["temporal_data"][["P", "T"]].eq(2.0).all(axis=None)
    assert calls == [
        "hindcast/hru_P_reanalysis.csv",
        "hindcast/hru_T_reanalysis.csv",
        str(intermediate / "operational" / "hru_P_control_member.csv"),
        str(intermediate / "operational" / "hru_T_control_member.csv"),
    ]


def test_default_database_call_ignores_recap_request_environment(state, monkeypatch):
    monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", "legacy")
    monkeypatch.setenv("SAPPHIRE_RECAP_WEATHER_ISSUE_DATE", "malformed")

    def read_meteo(meteo_type, *, skip, code, **kwargs):
        return pd.DataFrame() if skip else pd.DataFrame({"date": DATES, "code": code, "value": 2.0})

    interface = _db(monkeypatch, read_meteo)
    assert interface.get_base_data("hru")["temporal_data"][["P", "T"]].eq(2.0).all(axis=None)
    assert not state._lock_path.exists()


def test_database_uses_actual_client_endpoint_after_configuration_change(state, monkeypatch):
    _publish(state)
    monkeypatch.setenv("SAPPHIRE_API_URL", URL)
    interface = _db(
        monkeypatch,
        lambda **kwargs: pytest.fail("Unexpected API read from a different backend"),
    )
    interface.client.base_url = "http://other.example.test:8000"
    with pytest.raises(WeatherNotReady, match="backend"):
        interface.get_base_data("hru", recap_weather=WeatherReadRequest(ISSUE, FIRST, LAST))


def test_operational_forecast_reads_verified_weather_for_actual_date(state, monkeypatch):
    import run_forecast as runner

    _publish(state)
    monkeypatch.setenv("SAPPHIRE_RECAP_WEATHER_ISSUE_DATE", ISSUE.isoformat())
    monkeypatch.setenv("SAPPHIRE_RECAP_WEATHER_LAST_DAY", LAST.isoformat())
    monkeypatch.setattr(runner.sl, "load_environment", lambda: None)
    monkeypatch.setattr(runner, "SAPPHIRE_API_AVAILABLE", True)
    monkeypatch.setattr(runner, "get_today", lambda: pd.Timestamp(ISSUE))
    monkeypatch.setattr(runner, "_read_station_codes", lambda: ["42"])
    monkeypatch.setattr(runner.time, "sleep", lambda _: None)
    forecast_config = Mock()
    forecast_config.get_models_to_run.return_value = ["LR_Base"]
    forecast_config.get_model_execution_order.return_value = ["LR_Base"]
    forecast_config.get_forcing_HRU.return_value = "hru"
    forecast_config.get_model_dependencies.return_value = {}
    monkeypatch.setattr(runner, "ForecastConfig", lambda: forecast_config)
    # Operational scheduling can snap a late run's product date to the nominal day.
    nominal = pd.Timestamp(ISSUE) - pd.Timedelta(days=2)
    monkeypatch.setattr(runner, "check_valid_forecast_issue_date", Mock(return_value=nominal))
    run_model = Mock(return_value=True)
    monkeypatch.setattr(runner, "run_single_model", run_model)

    def read_meteo(meteo_type, *, skip, code, **kwargs):
        _assert_reader_lease(state)
        return pd.DataFrame() if skip else pd.DataFrame({"date": DATES, "code": code, "value": 2.0})

    interface = _db(monkeypatch, read_meteo)
    monkeypatch.setattr(runner, "DataInterfaceDB", lambda station_codes: interface)

    assert runner.run_forecast()
    model_inputs = run_model.call_args.kwargs
    assert model_inputs["issue_date"] == nominal
    assert model_inputs["temporal_data"][["P", "T"]].eq(2.0).all(axis=None)
