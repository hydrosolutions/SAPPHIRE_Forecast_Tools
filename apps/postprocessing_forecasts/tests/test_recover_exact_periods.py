"""Test exact derived-period repairs through the real serializers and readers."""

import datetime as dt
from contextlib import contextmanager
from dataclasses import replace

import pandas as pd
import pytest
import setup_library as sl
from src import recovered_periods as recovery

ISSUE = dt.date(2020, 3, 10)
STATION = "901"
MODEL_NAMES = {"TFT": "TFT", "TIDE": "TiDE", "TSMIXER": "TSMixer", "NE": "NE", "EM": "EM"}


class ForecastAPI:
    def __init__(self):
        self.active = False
        self.periods = {}
        self.raw = {}
        self.skills = []
        self.requests = []
        self.writes = []
        self.fail_models = set()
        self.insert_on_second_read = None
        self.lr = None

    @contextmanager
    def lock(self):
        assert not self.active
        self.active = True
        try:
            yield
        finally:
            self.active = False

    def readiness_check(self):
        assert self.active
        return True

    def _get(self, path, params):
        assert self.active
        assert params["code"] == STATION
        assert params["start_date"] == params["end_date"] == ISSUE.isoformat()
        assert params["skip"] == 0
        model = params.get("model")
        horizon = params["horizon"]
        self.requests.append((path, horizon, model))
        if model in self.fail_models:
            raise OSError("API unavailable")
        if horizon == "day":
            return [row.copy() for row in self.raw.get(model, [])]
        assert horizon == "pentad"
        if path != "/forecast/":
            return [self.lr.copy()] if self.lr is not None else []
        key = (STATION, ISSUE.isoformat(), model)
        reads = self.requests.count((path, horizon, model))
        if reads == 2 and self.insert_on_second_read is not None:
            self.periods[key] = self.insert_on_second_read.copy()
        return [self.periods[key].copy()] if key in self.periods else []

    def write_forecasts(self, records):
        assert self.active
        for record in records:
            assert record["date"] == ISSUE.isoformat()
            assert record["target"] == (ISSUE + dt.timedelta(days=1)).isoformat()
            assert record["code"] == STATION
            assert record["horizon_type"] == "pentad"
            key = (STATION, ISSUE.isoformat(), record["model_type"])
            self.periods[key] = {**record, "flag": None}
            self.writes.append(record.copy())
        return len(records)

    def read_skill_metrics(self, **params):
        assert self.active
        assert params["code"] == STATION
        assert params["horizon"] == "pentad"
        return pd.DataFrame(self.skills)

    def add_day(self, model, value=3.0):
        name = MODEL_NAMES[model]
        self.raw[name] = [
            dict(
                period_record(model, value=value),
                target=(ISSUE + dt.timedelta(days=step)).isoformat(),
                horizon_type="day",
                horizon_value=(ISSUE + dt.timedelta(days=step)).timetuple().tm_yday,
                horizon_in_year=(ISSUE + dt.timedelta(days=step)).timetuple().tm_yday,
                flag=0,
            )
            for step in range(1, 12)
        ]

    def add_skills(self, *models):
        self.skills.extend(
            {
                "code": STATION,
                "model_type": "LR" if model == "LR" else MODEL_NAMES[model],
                "horizon_in_year": recovery.data_reader._period_in_year_for_date(
                    ISSUE + dt.timedelta(days=1), "pentad"
                ),
                "nse": 0.9,
                "n_pairs": 100,
                "mae": 0.1,
                "accuracy": 0.9,
                "sdivsigma": 0.2,
                "delta": 0.1,
            }
            for model in models
        )


def period_record(model, value=3.0, composition=None):
    target = ISSUE + dt.timedelta(days=1)
    return {
        "date": ISSUE.isoformat(),
        "target": target.isoformat(),
        "code": STATION,
        "model_type": MODEL_NAMES[model],
        "horizon_type": "pentad",
        "horizon_value": recovery.data_reader._period_in_month_for_date(target, "pentad"),
        "horizon_in_year": recovery.data_reader._period_in_year_for_date(target, "pentad"),
        "flag": None,
        "composition": composition,
        "forecasted_discharge": value,
        "q05": value - 2.0 if value is not None else None,
        "q25": value - 1.0 if value is not None else None,
        "q75": value + 1.0 if value is not None else None,
        "q95": value + 2.0 if value is not None else None,
    }


@pytest.fixture
def exact(monkeypatch, pentad_config):
    api = ForecastAPI()
    monkeypatch.setenv("SAPPHIRE_API_ENABLED", "true")
    monkeypatch.setenv("SAPPHIRE_TEST_ENV", "false")
    monkeypatch.setenv("ML_FAILED_ISSUE_RECOVERY_ENABLED", "true")
    monkeypatch.setattr(recovery.api_writer, "SAPPHIRE_API_AVAILABLE", True)
    monkeypatch.setattr(recovery.api_writer, "_get_postprocessing_client", lambda: api)
    monkeypatch.setattr(recovery.data_reader, "SAPPHIRE_API_AVAILABLE", True)
    monkeypatch.setattr(recovery.data_reader, "SapphirePostprocessingClient", lambda **_: api)
    config = replace(pentad_config, neural_ensemble_func=sl.calculate_neural_ensemble_forecast)

    def run(planned, *, issue=ISSUE, **kwargs):
        return recovery.repair_exact_issue(
            config,
            issue,
            STATION,
            planned_members=planned,
            client=api,
            write_lock=api.lock(),
            **kwargs,
        )

    return api, run


def test_exact_repair_builds_individuals_and_waits_for_complete_ensemble_inputs(exact):
    api, run = exact
    plan = {
        "TFT": ["TFT"],
        "TIDE": ["TIDE"],
        "NE": ["TFT", "TIDE"],
        "EM": ["TFT", "TIDE"],
    }
    healthy_unselected = (STATION, ISSUE.isoformat(), "TSMixer")
    older = (STATION, "2020-03-05", "TFT")
    api.periods[healthy_unselected] = period_record("TSMIXER", value=70.0)
    api.periods[older] = {**period_record("TFT", value=90.0), "date": older[1]}
    api.add_day("TFT")
    api.raw["TFT"][6]["forecasted_discharge"] = 999.0

    first = run(plan)
    assert first["status"] == "pending", first
    assert first["written"] == ["TFT"]
    assert set(first["pending"]) == {"TIDE", "NE", "EM"}
    assert api.writes[0]["forecasted_discharge"] == 3.0

    api.add_day("TIDE", 5.0)
    second = run(plan)
    assert second["status"] == "pending", second
    assert second["written"] == ["TIDE", "NE"]
    assert second["healthy"] == ["TFT"]
    assert set(second["pending"]) == {"EM"}
    assert recovery._members(api.writes[-1]["composition"]) == {"TFT", "TIDE"}

    api.add_skills("TFT")
    pending = run(plan)
    assert set(pending["pending"]) == {"EM"}, pending
    api.add_skills("TIDE")
    finished = run(plan)
    assert finished["status"] == "complete", finished
    assert finished["written"] == ["EM"]
    assert recovery._members(api.writes[-1]["composition"]) == {"TFT", "TIDE"}

    assert run(plan)["written"] == []
    assert len(api.writes) == 4
    assert api.periods[healthy_unselected]["forecasted_discharge"] == 70.0
    assert api.periods[older]["forecasted_discharge"] == 90.0
    assert not any(model == "TSMixer" for _, _, model in api.requests)


def test_lr_can_be_an_exact_ensemble_source_and_is_never_written(exact):
    api, run = exact
    api.add_day("TFT")
    plan = {"NE": ["TFT"], "EM": ["TFT", "LR"]}
    pending = run(plan)
    assert set(pending["pending"]) == {"EM"}, pending

    api.lr = {
        key: value
        for key, value in period_record("TFT", value=5.0).items()
        if key in recovery.data_reader._RECOVERY_LR_REQUIRED_COLS
    }
    api.add_skills("TFT", "LR")
    finished = run(plan)
    assert finished["written"] == ["EM"], finished
    assert [record["model_type"] for record in api.writes] == ["NE", "EM"]
    assert recovery._members(api.writes[-1]["composition"]) == {"LR", "TFT"}


def test_confirmed_empty_inputs_are_pending_and_outage_fails(exact):
    api, run = exact
    plan = {"TFT": ["TFT"]}
    empty = run(plan)
    assert empty["status"] == "pending"
    assert empty["pending"] == {"TFT": "incomplete sources: TFT"}
    api.fail_models.add("TFT")
    outage = run(plan)
    assert outage["status"] == "error"
    assert not outage["pending"]
    assert not api.writes


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("date", "2020-03-05"),
        ("code", "902"),
        ("horizon_type", "pentad"),
        ("model_type", "TiDE"),
    ],
)
def test_mismatched_source_scope_is_a_hard_failure(exact, field, value):
    api, run = exact
    api.add_day("TFT")
    api.raw["TFT"][0][field] = value
    result = run({"TFT": ["TFT"], "NE": ["TFT"]})
    assert result["status"] == "error"
    assert set(result["errors"]) == {"TFT", "NE"}
    assert not api.writes


def test_off_boundary_rejected_before_any_read(exact):
    api, run = exact
    with pytest.raises(ValueError, match="boundary"):
        run({"TFT": ["TFT"]}, issue=ISSUE + dt.timedelta(days=1))
    assert not api.requests


def test_existing_empty_requires_explicit_approval(exact):
    api, run = exact
    api.add_day("TFT")
    key = (STATION, ISSUE.isoformat(), "TFT")
    api.periods[key] = period_record("TFT", value=None)
    assert run({"TFT": ["TFT"]})["status"] == "pending"
    assert not api.writes
    repaired = run({"TFT": ["TFT"]}, approved_empty_models=["TFT"])
    assert repaired["written"] == ["TFT"], repaired


def test_fresh_destination_read_protects_new_healthy_row(exact):
    api, run = exact
    api.add_day("TFT")
    api.insert_on_second_read = period_record("TFT", value=9.0)
    outcome = run({"TFT": ["TFT"]})
    assert outcome["status"] == "complete", outcome
    assert outcome["healthy"] == ["TFT"]
    assert not api.writes


def test_existing_ensemble_with_incomplete_membership_is_never_overwritten(exact):
    api, run = exact
    api.add_day("TFT")
    api.add_day("TIDE")
    api.periods[(STATION, ISSUE.isoformat(), "NE")] = period_record("NE", composition="TFT")
    result = run({"NE": ["TFT", "TIDE"]})
    assert result["status"] == "pending"
    assert not api.writes
