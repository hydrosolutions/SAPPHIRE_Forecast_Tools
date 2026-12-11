"""Exercise the existing ordinary DAY selector through the read-only planner."""

import json
import sys
from unittest.mock import Mock

import pytest
import recover_failed_forecasts as recovery

ISSUE = "2020-03-12"


def write_config(path, filename, stations):
    (path / filename).write_text(json.dumps({"stationsID": stations}))


@pytest.fixture
def configured_plan(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    import recalculate_nan_forecasts
    import setup_library
    from scr import utils_ml_forecast

    monkeypatch.setenv("ieasyhydroforecast_run_ML_models", "True")
    monkeypatch.setenv("ieasyhydroforecast_available_ML_models", "TFT,TIDE,TSMIXER")
    monkeypatch.setenv("ieasyforecast_configuration_path", str(tmp_path))
    monkeypatch.setenv("ieasyforecast_config_file_station_selection", "pentad.json")
    monkeypatch.setenv("ieasyforecast_config_file_station_selection_decad", "decad.json")
    monkeypatch.setenv("ieasyhydroforecast_config_hydroposts_available_for_ml_forecasts", "ml.json")
    write_config(tmp_path, "pentad.json", ["903", "901", "904"])
    write_config(tmp_path, "decad.json", ["903", "902", "905"])
    write_config(
        tmp_path,
        "ml.json",
        {
            "901": {"TFT": True, "TIDE": False},
            "902": {"TFT": False, "TIDE": True},
            "903": {"TFT": True, "TIDE": True},
            "904": {"TFT": False, "TIDE": False},
            "906": {"TFT": True, "TIDE": True},
        },
    )
    monkeypatch.setattr(setup_library, "load_environment", lambda: print("config loaded"))
    for module, name in [
        (recovery, "Backend"),
        (recovery, "audit_directory"),
        (recovery, "forecast_write_lease"),
        (recalculate_nan_forecasts, "SapphirePostprocessingClient"),
        (utils_ml_forecast, "SapphirePostprocessingClient"),
    ]:
        monkeypatch.setattr(module, name, Mock(side_effect=AssertionError(name)))


def plan_args(*, issue=ISSUE, forecast=ISSUE, station_flags=("--configured-stations",)):
    return [
        "recover_failed_forecasts.py",
        "--plan-deferred-day",
        "--issue-dates",
        issue,
        "--forecast-date",
        forecast,
        "--models",
        "TIDE",
        "TFT",
        *station_flags,
    ]


def test_deferred_day_planner_uses_normal_station_union_and_per_model_eligibility(
    configured_plan, monkeypatch, capsys
):
    monkeypatch.setattr(sys, "argv", plan_args())

    assert recovery.main() == 0
    output = capsys.readouterr()
    assert output.out == (
        '{"status":"planned","issue_date":"2020-03-12",'
        '"models":{"TFT":["901","903"],"TIDE":["902","903"]}}\n'
    )
    assert "config loaded" in output.err


@pytest.mark.parametrize(
    "args",
    [
        plan_args(forecast="2020-03-13"),
        plan_args(station_flags=("--stations", "901")),
        plan_args() + ["--execute"],
        plan_args() + ["--late-weather"],
        plan_args() + ["--audit-dir", "audit"],
    ],
)
def test_deferred_day_planner_rejects_other_recovery_modes(
    configured_plan, args, monkeypatch, capsys
):
    monkeypatch.setattr(sys, "argv", args)

    with pytest.raises(SystemExit) as raised:
        recovery.main()

    assert raised.value.code == 2
    output = capsys.readouterr()
    assert output.out == ""
    assert "config loaded" not in output.err


@pytest.mark.parametrize("include_canonical", [False, True])
def test_deferred_day_planner_rejects_station_aliases(
    configured_plan, include_canonical, monkeypatch, tmp_path, capsys
):
    codes = ["00901", "901"] if include_canonical else ["00901"]
    write_config(tmp_path, "pentad.json", codes)
    write_config(tmp_path, "ml.json", {"00901": {"TFT": True, "TIDE": False}})
    monkeypatch.setattr(sys, "argv", plan_args())

    with pytest.raises(SystemExit) as raised:
        recovery.main()

    assert raised.value.code == 2
    output = capsys.readouterr()
    assert output.out == ""
    reason = "aliases overlap" if include_canonical else "outside the configured recovery scope"
    assert reason in output.err


@pytest.mark.parametrize("enabled,models", [("False", "TFT,TIDE"), ("True", "TFT")])
def test_deferred_day_planner_requires_operational_model_enablement(
    configured_plan, enabled, models, monkeypatch, capsys
):
    monkeypatch.setenv("ieasyhydroforecast_run_ML_models", enabled)
    monkeypatch.setenv("ieasyhydroforecast_available_ML_models", models)
    monkeypatch.setattr(sys, "argv", plan_args())

    with pytest.raises(SystemExit) as raised:
        recovery.main()

    assert raised.value.code == 2
    assert capsys.readouterr().out == ""
