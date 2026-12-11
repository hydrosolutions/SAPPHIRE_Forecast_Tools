"""Exercise the schedule and normal CLI together with synthetic configurations."""

import json
import runpy
import sys
from datetime import date
from pathlib import Path
from unittest.mock import Mock

import data_interface
import lt_schedule_query
import lt_utils
import pandas as pd
import pytest
from __init__ import get_today, initialize_today

APP = Path(__file__).resolve().parents[1]
ISSUE_DAY_10 = 10
ISSUE_DAY_25 = 25


@pytest.fixture
def forecast_fixture(tmp_path, monkeypatch):
    def write_json(path, contents):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(contents))

    monkeypatch.setattr(lt_schedule_query.sl, "load_environment", lambda: None)
    for key, value in {
        "ieasyhydroforecast_configuration_path": str(tmp_path),
        "ieasyforecast_configuration_path": str(tmp_path),
        "ieasyforecast_config_file_station_selection": "stations.json",
        "ieasyforecast_intermediate_data_path": str(tmp_path),
        "ieasyhydroforecast_ml_long_term_configuration": "config",
        "ieasyhydroforecast_ml_long_term_output_path": "forecasts",
        "ieasyhydroforecast_ml_long_term_supported_modes": "month_0,month_1,month_2,month_3",
    }.items():
        monkeypatch.setenv(key, value)
    write_json(tmp_path / "stations.json", {"stationsID": ["synthetic"]})

    def make_mode(
        mode, issue_day, months_by_model, dependencies=None, *, model_type="linear_regression"
    ):
        config = {
            "model_folder": f"models/{mode}",
            "models_to_use": {"Members": list(months_by_model)},
            "model_dependencies": dependencies or {},
            "data_dependencies": {},
            "operational_issue_day": issue_day,
            "operational_month_lead_time": int(mode[-1]),
            "prediction_horizon": 30,
            "offset": 0,
            "forecast_days": [ISSUE_DAY_10, ISSUE_DAY_25],
            "forecast_horizon_months": 1,
            "calendar_month_adjustment": False,
            "forcing_HRU": "synthetic",
        }
        write_json(tmp_path / "config" / f"{mode}.json", config)
        for model, months in months_by_model.items():
            directory = tmp_path / "models" / mode / "Members" / model
            general_config = {"model_type": model_type}
            if months is not None:
                general_config["forecast_months"] = months
            write_json(directory / "general_config.json", general_config)
            for name in ("model_config.json", "feature_config.json", "data_paths.json"):
                write_json(directory / name, {})

    inputs = Mock(
        return_value={
            "temporal_data": pd.DataFrame(),
            "static_data": pd.DataFrame(),
            "offset_date_base": 0,
            "offset_date_discharge": 0,
        },
    )

    class FakeDataInterface:
        def __init__(self, **kwargs):
            pass

        get_base_data = staticmethod(inputs)

    for name in ("DataInterface", "DataInterfaceDB"):
        monkeypatch.setattr(data_interface, name, FakeDataInterface)

    def make_model(*, model_name, **kwargs):
        model = Mock()
        model.predict_operational.side_effect = lambda today: pd.DataFrame(
            {
                "date": [today],
                "code": ["synthetic"],
                "valid_from": [today],
                "valid_to": [today],
                f"Q_{model_name}": [1.0],
            },
        )
        return model

    create = Mock(side_effect=make_model)
    save = Mock(return_value=True)
    monkeypatch.setattr(lt_utils, "create_model_instance", create)
    monkeypatch.setattr(lt_utils, "save_forecast", save)
    monkeypatch.setattr("time.sleep", lambda seconds: None)

    def run_cli(mode, today, *args):
        monkeypatch.setenv("lt_forecast_mode", mode)
        monkeypatch.setattr(sys, "argv", ["run_forecast.py", "--today", today, *args])
        with pytest.raises(SystemExit) as result:
            runpy.run_path(str(APP / "run_forecast.py"), run_name="__main__")
        return result.value.code

    previous_today = get_today()
    yield make_mode, run_cli, inputs, create, save
    initialize_today(previous_today)


@pytest.mark.parametrize("today", ["2026-11-29", "2026-11-30"])
def test_month_end_keeps_the_due_modes(forecast_fixture, today):
    make_mode, run_cli, inputs, create, save = forecast_fixture
    make_mode(
        "month_0",
        ISSUE_DAY_10,
        {"LR_Base": [12], "LR_SM": [12], "SM_GBT_LR": [12], "MC_ALD": [12]},
        {"SM_GBT_LR": ["LR_Base", "LR_SM"], "MC_ALD": ["SM_GBT_LR"]},
    )
    for lead in (1, 2, 3):
        make_mode(f"month_{lead}", ISSUE_DAY_25, {"LR_Base": [11]})

    schedule = lt_schedule_query.query_schedule(pd.Timestamp(today))

    assert schedule["active_modes"] == ["month_1", "month_2", "month_3"]
    assert "month_0" in schedule["skipped_modes"]
    assert run_cli("month_0", today) == 0
    inputs.assert_not_called()
    create.assert_not_called()
    save.assert_not_called()
    for mode in schedule["active_modes"]:
        assert run_cli(mode, today) == 0
    assert inputs.call_count == create.call_count == save.call_count == 3


@pytest.mark.parametrize("delivery_success", [True, False])
def test_mixed_calendar_runs_due_model_and_preserves_delivery_status(
    forecast_fixture,
    monkeypatch,
    delivery_success,
):
    make_mode, run_cli, _, create, save = forecast_fixture
    make_mode("month_0", ISSUE_DAY_10, {"LR_Base": None, "LR_SM": [12]})
    monkeypatch.setenv("ieasyhydroforecast_ml_long_term_supported_modes", "month_0")
    save.return_value = delivery_success

    assert lt_schedule_query.query_schedule(pd.Timestamp("2026-11-10"))["active_modes"] == [
        "month_0",
    ]
    assert run_cli("month_0", "2026-11-10") == int(not delivery_success)
    assert [call.kwargs["model_name"] for call in create.call_args_list] == ["LR_Base"]
    assert [call.kwargs["model_name"] for call in save.call_args_list] == ["LR_Base"]


@pytest.mark.parametrize(
    ("local_day", "issue_day", "months", "effective_issue"),
    [
        ("2026-11-05", 10, [11], "2026-11-05"),
        ("2026-11-15", 10, [11], "2026-11-10"),
        ("2026-11-16", 10, [11], None),
        ("2024-03-01", 31, [2], "2024-02-29"),
        ("2026-01-01", 31, [12], "2025-12-31"),
    ],
)
def test_due_member_query_is_read_only_and_matches_operational_keys(
    forecast_fixture, tmp_path, monkeypatch, capsys, local_day, issue_day, months, effective_issue
):
    make_mode, run_cli, _, _, save = forecast_fixture
    make_mode("month_0", issue_day, {"LR_Base": months, "LR_SM": [6], "LR_SM_DT": months})
    monkeypatch.setenv("ieasyhydroforecast_ml_long_term_supported_modes", "monthly,month_0")
    files = {path: path.read_bytes() for path in tmp_path.rglob("*.json")}
    expected = (
        {model: effective_issue for model in ("LR_Base", "LR_SM_DT")} if effective_issue else {}
    )

    due = lt_schedule_query.query_due_members(date.fromisoformat(local_day))

    assert due == (
        {"month_0": {m: date.fromisoformat(d) for m, d in expected.items()}} if expected else {}
    )
    monkeypatch.setattr(
        sys, "argv", ["lt_schedule_query.py", "--due-members", "--today", local_day]
    )
    lt_schedule_query.main()
    assert json.loads(capsys.readouterr().out.splitlines()[-1]) == {
        "due_members": {"month_0": expected} if expected else {}
    }
    assert {path: path.read_bytes() for path in tmp_path.rglob("*.json")} == files

    assert run_cli("month_0", local_day) == 0
    assert {
        call.kwargs["model_name"]: call.kwargs["forecast_df"]["date"].iloc[0].date().isoformat()
        for call in save.call_args_list
    } == expected


@pytest.mark.parametrize(
    ("station_selection", "local_day", "effective_issue"),
    [
        (["090001", 90002], "2026-11-05", "2026-11-05"),
        ({"090001": {}, "90002": {}}, "2026-11-15", "2026-11-10"),
    ],
)
def test_replay_keys_match_scheduled_raw_scope_without_io(
    forecast_fixture, tmp_path, monkeypatch, capsys, station_selection, local_day, effective_issue
):
    import lt_recovery

    make_mode, _, inputs, create, save = forecast_fixture
    make_mode("month_0", ISSUE_DAY_10, {"LR_Base": [11], "LR_SM": [6], "Skilled Mean": [11]})
    make_mode("quarter_1", ISSUE_DAY_10, {"SM_GBT_Norm": [11]})
    quarter_path = tmp_path / "config" / "quarter_1.json"
    quarter = json.loads(quarter_path.read_text())
    quarter.update(horizon_type="quarter", forecast_horizon_months=3)
    quarter_path.write_text(json.dumps(quarter))
    (tmp_path / "stations.json").write_text(json.dumps({"stationsID": station_selection}))
    monkeypatch.setenv(
        "ieasyhydroforecast_ml_long_term_supported_modes", "monthly,month_0,quarter_1"
    )
    api = Mock(side_effect=AssertionError("Schedule query must not construct an API client"))
    monkeypatch.setattr(lt_recovery, "build_postprocessing_client", api)
    files = {path: path.read_bytes() for path in tmp_path.rglob("*.json")}

    expected = [
        {
            "mode": mode,
            "member": model,
            "input_code": original,
            "horizon_type": horizon,
            "horizon_value": lead,
            "code": canonical,
            "date": effective_issue,
            "model_type": model,
            "valid_from": start,
            "valid_to": end,
        }
        for mode, model, horizon, lead, start, end in (
            ("month_0", "LR_Base", "month", 0, "2026-11-01", "2026-11-30"),
            ("quarter_1", "SM_GBT_Norm", "quarter", 1, "2026-12-01", "2027-02-28"),
        )
        for original, canonical in (("090001", "90001"), ("90002", "90002"))
    ]
    assert lt_schedule_query.query_scheduled_replay_keys(date.fromisoformat(local_day)) == expected

    monkeypatch.setattr(
        sys, "argv", ["lt_schedule_query.py", "--replay-keys", "--today", local_day]
    )
    lt_schedule_query.main()
    assert json.loads(capsys.readouterr().out) == {
        "reference_date": local_day,
        "replay_keys": expected,
    }
    assert {path: path.read_bytes() for path in tmp_path.rglob("*.json")} == files
    for operation in (api, inputs, create, save):
        operation.assert_not_called()


@pytest.mark.parametrize("collision", ["mode", "station"])
def test_replay_keys_reject_duplicate_api_identity(
    forecast_fixture, tmp_path, monkeypatch, collision
):
    make_mode, _, _, _, _ = forecast_fixture
    make_mode("month_0", ISSUE_DAY_10, {"LR_Base": [11]})
    make_mode("month_1", ISSUE_DAY_10, {"LR_Base": [11]})
    monkeypatch.setenv("ieasyhydroforecast_ml_long_term_supported_modes", "month_0,month_1")
    codes = ["090001"]
    if collision == "station":
        codes.append("90001")
    else:
        path = tmp_path / "config" / "month_1.json"
        config = json.loads(path.read_text())
        config["operational_month_lead_time"] = 0
        path.write_text(json.dumps(config))
    (tmp_path / "stations.json").write_text(json.dumps({"stationsID": codes}))
    reason = "unique configured station codes" if collision == "station" else "duplicate raw API"

    with pytest.raises(ValueError, match=reason):
        lt_schedule_query.query_scheduled_replay_keys(date(2026, 11, 10))


def test_due_model_with_undelivered_dependency_fails(forecast_fixture):
    make_mode, run_cli, _, create, save = forecast_fixture
    make_mode(
        "month_0",
        ISSUE_DAY_10,
        {"LR_Base": [11], "SM_GBT_LR": [11]},
        {"SM_GBT_LR": ["LR_Base"]},
    )
    save.return_value = False

    assert run_cli("month_0", "2026-11-10") == 1
    assert [call.kwargs["model_name"] for call in create.call_args_list] == ["LR_Base"]
    assert [call.kwargs["model_name"] for call in save.call_args_list] == ["LR_Base"]


@pytest.mark.parametrize(
    "model_output", ["complete", "with_placeholders", "all_placeholders", "wrong_date"]
)
def test_manifest_records_effective_date_and_rejects_mismatched_output(
    forecast_fixture, tmp_path, model_output
):
    make_mode, run_cli, _, create, save = forecast_fixture
    make_mode("month_0", ISSUE_DAY_10, {"LR_Base": [11], "LR_SM": [12]})
    if model_output != "complete":
        make_model = create.side_effect

        def model_with_modified_output(**kwargs):
            model = make_model(**kwargs)
            predict = model.predict_operational.side_effect

            def forecast(today):
                result = predict(today)
                if model_output == "wrong_date":
                    return result.assign(date=today + pd.Timedelta(days=1))
                placeholder = result.assign(
                    code="missing", date=pd.NaT, valid_from=pd.NaT, valid_to=pd.NaT
                )
                if model_output == "all_placeholders":
                    return placeholder
                return pd.concat([result, placeholder], ignore_index=True)

            model.predict_operational.side_effect = forecast
            return model

        create.side_effect = model_with_modified_output

    should_fail = model_output in {"all_placeholders", "wrong_date"}
    path = tmp_path / "month_0.json"
    assert run_cli("month_0", "2026-11-13", "--validation-manifest", str(path)) == int(should_fail)
    assert json.loads(path.read_text()) == {
        "forecast_date": "2026-11-13",
        "mode": "month_0",
        "horizon_type": "month",
        "horizon_value": 0,
        "model_issue_dates": {"LR_Base": "2026-11-10"},
    }
    if should_fail:
        save.assert_not_called()
    else:
        assert save.call_args.kwargs["forecast_df"]["date"].iloc[0] == pd.Timestamp("2026-11-10")


@pytest.mark.parametrize(
    ("issue", "input_age", "with_manifest", "valid_from", "valid_to"),
    [
        ("2026-12-08", 1, True, "2026-12-01", "2026-12-31"),
        ("2026-01-01", 2, False, "2026-01-01", "2026-01-31"),
        ("2026-01-01", 3, False, None, None),
        ("2026-01-01", -1, True, None, None),
    ],
)
def test_uncertainty_model_publishes_on_the_issue_date_when_using_earlier_inputs(
    forecast_fixture, tmp_path, issue, input_age, with_manifest, valid_from, valid_to
):
    make_mode, run_cli, _, create, save = forecast_fixture
    issue_day = pd.Timestamp(issue)
    make_mode(
        "month_0", issue_day.day, {"MC_ALD": [issue_day.month]}, model_type="UncertaintyMixture"
    )
    model = Mock()
    model.general_config = {"allowable_delay": 2}
    model.predict_operational.return_value = pd.DataFrame(
        {
            "date": [issue_day, issue_day - pd.Timedelta(days=input_age), pd.NaT],
            "code": [1, 2, 3],
            "valid_from": [issue_day, issue_day, pd.NaT],
            "valid_to": [issue_day + pd.Timedelta(days=30)] * 2 + [pd.NaT],
            "Q_MC_ALD": [2.0, 3.0, None],
        }
    )
    create.side_effect = None
    create.return_value = model

    args = ["--validation-manifest", str(tmp_path / "month_0.json")] if with_manifest else []
    assert run_cli("month_0", issue, *args) == int(valid_from is None)
    model.predict_operational.assert_called_once_with(today=issue_day)
    if valid_from is None:
        save.assert_not_called()
        return

    save.assert_called_once()
    frame = save.call_args.kwargs["forecast_df"]
    records = lt_utils.prepare_long_forecast_records(frame, "MC_ALD", "month", 0)
    assert [(row["code"], row["q"], row["flag"]) for row in records] == [
        ("1", 2.0, 0),
        ("2", 3.0, 0),
    ]
    assert {(row["date"], row["valid_from"], row["valid_to"]) for row in records} == {
        (issue, valid_from, valid_to)
    }
