"""Test exact derived-period repairs through the real serializers and readers."""

import datetime as dt
import json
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
    def __init__(self, horizon):
        self.active = False
        self.horizon = horizon
        self.api_horizon = "decade" if horizon == "decad" else horizon
        self.periods = {}
        self.raw = {}
        self.skills = []
        self.requests = []
        self.source_requests = []
        self.writes = []
        self.fail_models = set()
        self.fail_sources = set()
        self.insert_on_second_read = None
        self.lr = None
        self.lr_contributors = {}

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
        code = params["code"]
        assert params["start_date"] == params["end_date"] == ISSUE.isoformat()
        assert params["skip"] == 0
        model = params.get("model")
        horizon = params["horizon"]
        self.requests.append((path, horizon, model))
        if model in self.fail_models:
            raise OSError("API unavailable")
        if horizon == "day":
            self.source_requests.append((code, model))
            if (code, model) in self.fail_sources:
                raise OSError("Source unavailable")
            key = model if code == STATION else (code, model)
            return [row.copy() for row in self.raw.get(key, [])]
        assert horizon == self.api_horizon
        if path != "/forecast/":
            self.source_requests.append((code, "LR"))
            row = self.lr if code == STATION else self.lr_contributors.get(code)
            return [row.copy()] if row is not None else []
        assert code == STATION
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
            assert record["horizon_type"] == self.api_horizon
            key = (STATION, ISSUE.isoformat(), record["model_type"])
            self.periods[key] = {**record, "flag": None}
            self.writes.append(record.copy())
        return len(records)

    def read_skill_metrics(self, **params):
        assert self.active
        assert params["code"] == STATION
        assert params["horizon"] == self.api_horizon
        return pd.DataFrame(self.skills)

    def add_day(self, model, value=3.0, *, code=STATION, band_scale=1):
        name = MODEL_NAMES[model]
        key = name if code == STATION else (code, name)
        self.raw[key] = [
            dict(
                period_record(model, value=value, band_scale=band_scale),
                code=code,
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
                    ISSUE + dt.timedelta(days=1), self.horizon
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


def period_record(model, value=3.0, composition=None, *, horizon="pentad", band_scale=1):
    target = ISSUE + dt.timedelta(days=1)
    return {
        "date": ISSUE.isoformat(),
        "target": target.isoformat(),
        "code": STATION,
        "model_type": MODEL_NAMES[model],
        "horizon_type": "decade" if horizon == "decad" else horizon,
        "horizon_value": recovery.data_reader._period_in_month_for_date(target, horizon),
        "horizon_in_year": recovery.data_reader._period_in_year_for_date(target, horizon),
        "flag": None,
        "composition": composition,
        "forecasted_discharge": value,
        "q05": value - 2.0 * band_scale if value is not None else None,
        "q25": value - band_scale if value is not None else None,
        "q75": value + band_scale if value is not None else None,
        "q95": value + 2.0 * band_scale if value is not None else None,
    }


@pytest.fixture
def exact(monkeypatch, request):
    horizon = getattr(request, "param", "pentad")
    config = request.getfixturevalue(f"{horizon}_config")
    api = ForecastAPI(horizon)
    monkeypatch.setenv("SAPPHIRE_API_ENABLED", "true")
    monkeypatch.setenv("SAPPHIRE_TEST_ENV", "false")
    monkeypatch.setenv("ML_FAILED_ISSUE_RECOVERY_ENABLED", "true")
    monkeypatch.delenv("ieasyforecast_virtual_stations", raising=False)
    monkeypatch.setattr(recovery.api_writer, "SAPPHIRE_API_AVAILABLE", True)
    monkeypatch.setattr(recovery.api_writer, "_get_postprocessing_client", lambda: api)
    monkeypatch.setattr(recovery.data_reader, "SAPPHIRE_API_AVAILABLE", True)
    monkeypatch.setattr(recovery.data_reader, "SapphirePostprocessingClient", lambda **_: api)
    ensemble = (
        sl.calculate_neural_ensemble_forecast_decade
        if horizon == "decad"
        else sl.calculate_neural_ensemble_forecast
    )
    config = replace(config, neural_ensemble_func=ensemble)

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


@pytest.fixture
def virtual_rules(exact, monkeypatch, tmp_path):
    api, _ = exact
    path = tmp_path / "virtual.json"
    monkeypatch.setenv("ieasyforecast_configuration_path", str(tmp_path))
    monkeypatch.setenv("ieasyforecast_virtual_stations", path.name)
    monkeypatch.setenv("ieasyforecast_config_file_station_selection", "pentad.json")
    monkeypatch.setenv("ieasyforecast_config_file_station_selection_decad", "decad.json")

    def write(rules, selected=(STATION, "001", "002", "003")):
        content = rules if isinstance(rules, str) else json.dumps({"virtualStations": rules})
        path.write_text(content)
        for horizon in ("pentad", "decad"):
            stations = selected if horizon == api.horizon else [STATION]
            (tmp_path / f"{horizon}.json").write_text(json.dumps({"stationsID": stations}))

    return write


def weighted_sum(weights):
    return {"combinationFunction": "sum", "weightByStation": weights}


@pytest.mark.parametrize("exact", ["pentad", "decad"], indirect=True)
def test_exact_period_capabilities_keep_selected_native_and_virtual_keys(
    exact, request, virtual_rules
):
    api, _ = exact
    config = request.getfixturevalue(f"{api.horizon}_config")
    selected = (STATION, "001", "002", "0905", "0906", "777")
    virtual_rules(
        {
            "0902": weighted_sum({"001": 0.25, "002": 1.5}),
            STATION: weighted_sum({"0902": 2, "001": 0.5}),
            "0905": weighted_sum({"005": 1}),
            "0906": weighted_sum({"005": 1}),
            "unrelated": weighted_sum({"0999": 1}),
        },
        selected=selected,
    )
    day_models = {
        "TFT": ["001", "002", "005", "0906", "0999"],
        "TIDE": ["001", "005"],
        "TSMIXER": [STATION, "002"],
    }

    roster = recovery.plan_exact_issue_capabilities(config, day_models)

    assert roster == {
        "001": ("TFT", "TIDE"),
        "002": ("TFT", "TSMIXER"),
        "0906": ("TFT",),
        STATION: ("TFT", "TSMIXER"),
    }
    assert not api.requests and not api.source_requests and not api.writes
    raw = pd.DataFrame(
        [
            {
                "code": code,
                "date": pd.Timestamp(ISSUE),
                "model_short": model,
                **dict.fromkeys(recovery.VALUES, 1.0),
            }
            for model, codes in day_models.items()
            for code in codes
            if code in selected
        ]
    )
    weighted = sl.calculate_virtual_stations_data(raw)
    assert roster == {
        code: tuple(sorted(rows["model_short"]))
        for code, rows in weighted.loc[weighted["code"].isin(selected)].groupby("code")
    }
    target = weighted.loc[weighted["code"] == STATION].set_index("model_short")
    assert target.loc["TSMIXER", "forecasted_discharge"] == 1.0
    assert target.loc["TFT", "forecasted_discharge"] == 4.0


@pytest.mark.parametrize(
    ("selected", "day_models", "error"),
    [
        (["001", STATION], {"TFT": ["1"]}, "Ambiguous padded station aliases"),
        (["001", STATION], {"TFT": [1]}, "requires string station codes"),
        (["001", STATION], {"TFT": ["001", "001"]}, "Duplicate station"),
        (["001", "001"], {"TFT": ["001"]}, "station selection is inconsistent"),
        (["001", STATION], {"ARIMA": ["001"]}, "Invalid exact DAY capability roster"),
    ],
)
def test_exact_period_capabilities_reject_inconsistent_station_keys(
    exact, virtual_rules, pentad_config, selected, day_models, error
):
    api, _ = exact
    virtual_rules({STATION: weighted_sum({"001": 1})}, selected=selected)
    with pytest.raises(ValueError, match=error):
        recovery.plan_exact_issue_capabilities(pentad_config, day_models)
    assert not api.requests and not api.writes


def test_exact_period_capabilities_reject_alias_in_virtual_contributors(
    exact, virtual_rules, pentad_config
):
    api, _ = exact
    virtual_rules({STATION: weighted_sum({"1": 1})}, selected=("001", STATION))
    with pytest.raises(ValueError, match="Ambiguous padded station aliases"):
        recovery.plan_exact_issue_capabilities(pentad_config, {"TFT": ["001"]})
    assert not api.requests and not api.writes


@pytest.mark.parametrize("exact", ["pentad", "decad"], indirect=True)
def test_virtual_members_are_weighted_before_both_ensembles(exact, virtual_rules):
    api, run = exact
    virtual_rules(
        {STATION: weighted_sum({"001": 0.25, "002": 1.5}), "other": {"bad": 0}},
        selected={STATION: {}, "001": {}, "002": {}},
    )
    for model, factor in [("TFT", 1), ("TIDE", 2)]:
        api.add_day(model, 4 * factor, code="001", band_scale=factor)
        api.add_day(model, 8 * factor, code="002", band_scale=2 * factor)
    api.add_skills("TFT", "TIDE")
    plan = {
        "TFT": ["TFT"],
        "TIDE": ["TIDE"],
        "NE": ["TFT", "TIDE"],
        "EM": ["TFT", "TIDE"],
    }

    result = run(plan)
    assert result["status"] == "complete", result
    assert result["written"] == list(plan)
    for row, factor in zip(api.writes, (1, 2, 1.5, 1.5), strict=True):
        assert [row[field] for field in recovery.VALUES] == pytest.approx(
            [factor * value for value in (13, 6.5, 9.75, 16.25, 19.5)]
        )
    assert all(recovery._members(row["composition"]) == {"TFT", "TIDE"} for row in api.writes[2:])
    assert set(api.source_requests) == {
        (code, model) for code in (STATION, "001", "002") for model in ("TFT", "TiDE")
    }
    assert len(api.source_requests) == 6
    assert run(plan)["written"] == []
    assert len(api.writes) == 4


def test_virtual_fallback_shares_the_same_config_snapshot_across_members(
    exact, virtual_rules, monkeypatch
):
    api, run = exact
    virtual_rules({STATION: weighted_sum({"001": 2})})
    api.add_day("TFT", 3, code="001")
    api.add_day("TIDE", 4, code="001")
    read = api._get

    def update_config_after_first_contributor(path, params):
        response = read(path, params)
        if (params["code"], params.get("model")) == ("001", "TFT"):
            virtual_rules({STATION: weighted_sum({"001": 3})}, selected=[STATION])
        return response

    monkeypatch.setattr(api, "_get", update_config_after_first_contributor)

    result = run({"TFT": ["TFT"], "TIDE": ["TIDE"]})
    assert result["written"] == ["TFT", "TIDE"], result
    assert [row["forecasted_discharge"] for row in api.writes] == [6, 8]


@pytest.mark.parametrize("intermediate_selected", [False, True])
def test_virtual_dependencies_use_earlier_rules_and_preserve_direct_twins(
    exact, virtual_rules, intermediate_selected
):
    api, run = exact
    selected = [STATION, "001", "002"]
    if intermediate_selected:
        selected.append("902")
    virtual_rules(
        {
            "902": weighted_sum({"001": 0.25, "002": 1.5}),
            STATION: weighted_sum({"902": 2, "002": 0.5}),
        },
        selected=selected,
    )
    api.add_day("TFT", 4, code="001")
    api.add_day("TFT", 8, code="002")
    api.add_day("TFT", 20, code="902")

    result = run({"TFT": ["TFT"]})
    assert result["written"] == ["TFT"], result
    assert len(api.writes) == 1
    expected = (44, 39, 41.5, 46.5, 49) if intermediate_selected else (30, 22, 26, 34, 38)
    assert [api.writes[0][field] for field in recovery.VALUES] == pytest.approx(expected)
    assert api.source_requests.count(("002", "TFT")) == 1
    assert (("902", "TFT") in api.source_requests) == intermediate_selected
    assert (("001", "TFT") in api.source_requests) == (not intermediate_selected)


def test_virtual_fallback_does_not_read_an_unselected_physical_contributor(exact, virtual_rules):
    api, run = exact
    virtual_rules({STATION: weighted_sum({"001": 1, "002": 1})}, selected=(STATION, "001"))
    api.add_day("TFT", code="001")
    api.add_day("TFT", code="002")

    result = run({"TFT": ["TFT"]})
    assert result["pending"] == {"TFT": "incomplete sources: TFT"}, result
    assert not api.writes
    assert api.source_requests == [(STATION, "TFT"), ("001", "TFT")]


def test_virtual_fallback_requires_a_selected_destination(exact, virtual_rules):
    api, run = exact
    virtual_rules({STATION: weighted_sum({"001": 1})}, selected=["001"])
    api.add_day("TFT", code="001")

    result = run({"TFT": ["TFT"]})
    assert result["pending"] == {"TFT": "incomplete sources: TFT"}, result
    assert not api.writes
    assert api.source_requests == [(STATION, "TFT")]


@pytest.mark.parametrize("exact", ["pentad", "decad"], indirect=True)
@pytest.mark.parametrize("partial_at_target", [False, True])
def test_partial_direct_virtual_source_stays_pending(exact, virtual_rules, partial_at_target):
    api, run = exact
    virtual_rules(
        {"902": weighted_sum({"001": 1}), STATION: weighted_sum({"902": 2})},
        selected=(STATION, "902", "001"),
    )
    code = STATION if partial_at_target else "902"
    api.add_day("TFT", 20, code=code)
    api.add_day("TFT", 10, code="001")
    key = "TFT" if partial_at_target else ("902", "TFT")
    del api.raw[key][5 if api.horizon == "pentad" else 10 :]

    result = run({"TFT": ["TFT"], "NE": ["TFT"]})
    assert set(result["pending"]) == {"TFT", "NE"}, result
    assert not api.writes
    assert api.source_requests == (
        [(STATION, "TFT")] if partial_at_target else [(STATION, "TFT"), ("902", "TFT")]
    )


def test_virtual_fallback_waits_for_every_contributor_and_surfaces_read_failure(
    exact, virtual_rules
):
    api, run = exact
    virtual_rules({STATION: weighted_sum({"001": 1.0, "002": 2.0, "003": 3.0})})
    api.add_day("TFT", code="001")
    api.add_day("TFT", code="002")
    api.raw[("002", "TFT")][0]["q95"] = None
    plan = {"TFT": ["TFT"], "NE": ["TFT"]}

    missing = run(plan)
    assert missing["status"] == "pending", missing
    assert set(missing["pending"]) == set(plan)
    api.fail_sources.add(("003", "TFT"))
    failed = run(plan)
    assert failed["status"] == "error", failed
    assert set(failed["errors"]) == set(plan)
    assert not api.writes


def test_virtual_fallback_does_not_override_a_destination_or_its_direct_source(
    exact, virtual_rules
):
    api, run = exact
    virtual_rules({STATION: weighted_sum({"001": 1.0, "002": 2.0})})
    api.add_day("TFT", 4, code=STATION)
    api.add_day("TFT", 30, code="001")
    api.add_day("TFT", 40, code="002")
    api.periods[(STATION, ISSUE.isoformat(), "TiDE")] = period_record("TIDE", value=90)

    result = run({"TFT": ["TFT"], "TIDE": ["TIDE"]})
    assert result["written"] == ["TFT"]
    assert result["healthy"] == ["TIDE"]
    assert api.writes[0]["forecasted_discharge"] == 4
    assert api.periods[(STATION, ISSUE.isoformat(), "TiDE")]["forecasted_discharge"] == 90
    assert api.source_requests == [(STATION, "TFT")]


@pytest.mark.parametrize("intermediate", [False, True])
def test_virtual_fallback_requires_quantiles_for_each_lr_contributor(
    exact, virtual_rules, intermediate
):
    api, run = exact
    direct = "902" if intermediate else "001"
    rules = {"902": weighted_sum({"001": 1})} if intermediate else {}
    rules[STATION] = weighted_sum({direct: 2})
    virtual_rules(rules, selected=(STATION, "902", "001"))
    api.add_day("TFT", 10, code="001")
    api.add_skills("TFT", "LR")
    api.lr_contributors[direct] = {
        key: value
        for key, value in period_record("TFT", value=4).items()
        if key in recovery.data_reader._RECOVERY_LR_REQUIRED_COLS
    }
    api.lr_contributors[direct]["code"] = direct

    result = run({"EM": ["TFT", "LR"]})
    assert result["pending"] == {"EM": "incomplete sources: LR"}, result
    assert not api.writes
    assert [code for code, model in api.source_requests if model == "LR"] == [STATION, direct]


def test_plan_uses_verified_virtual_members_and_canonical_skill_rules(
    exact, virtual_rules, pentad_config
):
    api, _ = exact
    config = replace(pentad_config, neural_ensemble_func=sl.calculate_neural_ensemble_forecast)
    virtual_rules({STATION: weighted_sum({"001": 2})})
    api.add_day("TFT", 3, code="001")
    api.add_skills("TFT", "TIDE", "TSMIXER", "LR")
    api.lr_contributors["001"] = {
        key: value
        for key, value in period_record("TFT", value=5).items()
        if key in recovery.data_reader._RECOVERY_LR_REQUIRED_COLS
    } | {"code": "001"}
    # Availability alone does not qualify a model for a skilled ensemble.
    api.skills[1]["nse"] = -0.1

    def plan():
        with api.lock():
            return recovery.plan_exact_issue_members(
                config, ISSUE, STATION, ("TFT", "TIDE"), client=api
            )

    assert plan() is None

    api.add_day("TIDE", 4, code="001")
    expected = {"TFT": ("TFT",), "TIDE": ("TIDE",), "NE": ("TFT", "TIDE")}
    assert plan() == expected

    api.lr = api.lr_contributors["001"] | {"code": STATION}
    assert plan() == expected | {"EM": ("LR", "TFT")}
    assert not any(model == "TSMixer" for _, model in api.source_requests)
    assert not api.writes


@pytest.mark.parametrize("skilled_ml", [("TFT",), ("TFT", "TIDE")])
def test_plan_with_null_lr_keeps_individuals_ne_and_eligible_em(
    exact, pentad_config, virtual_rules, skilled_ml
):
    api, run = exact
    config = replace(pentad_config, neural_ensemble_func=sl.calculate_neural_ensemble_forecast)
    virtual_rules({}, selected=(STATION,))
    api.add_day("TFT", 3)
    api.add_day("TIDE", 5)
    api.add_skills(*skilled_ml, "LR")
    api.lr = {
        key: value
        for key, value in period_record("TFT", value=None).items()
        if key in recovery.data_reader._RECOVERY_LR_REQUIRED_COLS
    }
    expected = {"TFT": ("TFT",), "TIDE": ("TIDE",), "NE": ("TFT", "TIDE")}
    if len(skilled_ml) == 2:
        expected["EM"] = skilled_ml

    with api.lock():
        planned = recovery.plan_exact_issue_members(
            config, ISSUE, STATION, ("TFT", "TIDE"), client=api
        )

    assert planned == expected
    assert not api.writes
    assert (STATION, "LR") in api.source_requests
    result = run(planned, approved_empty_models=planned)
    assert result["status"] == "complete", result
    assert set(result["written"]) == set(expected)
    if "EM" in planned:
        assert recovery._members(api.writes[-1]["composition"]) == {"TFT", "TIDE"}
        assert api.writes[-1]["forecasted_discharge"] == pytest.approx(4.0)


@pytest.mark.parametrize(
    "rules",
    [
        {STATION: {}},
        {STATION: weighted_sum({})},
        {STATION: weighted_sum({"001": True})},
        {STATION: weighted_sum({"001": -1.5})},
        {STATION: weighted_sum({"001": float("inf")})},
        {STATION: weighted_sum({" 001": 1})},
        {STATION: weighted_sum({STATION: 1})},
        {STATION: weighted_sum({"902": 1}), "902": weighted_sum({"001": 1})},
        {"902": weighted_sum({STATION: 1}), STATION: weighted_sum({"902": 1})},
        '{"virtualStations":{"901":{"combinationFunction":"sum","weightByStation":{"001":1,"001":2}}}}',
        '{"virtualStations":',
    ],
)
def test_invalid_virtual_configuration_blocks_only_fallback(exact, virtual_rules, rules):
    api, run = exact
    virtual_rules(rules)
    api.add_day("TIDE")
    result = run({"TFT": ["TFT"], "TIDE": ["TIDE"], "NE": ["TFT", "TIDE"]})
    assert result["status"] == "error", result
    assert set(result["errors"]) == {"TFT", "NE"}
    assert result["written"] == ["TIDE"]
    assert api.source_requests == [(STATION, "TFT"), (STATION, "TiDE")]
