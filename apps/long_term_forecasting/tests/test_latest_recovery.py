"""Latest-only LT recovery; all identifiers and forecast values are synthetic."""

import copy
import datetime as dt
import json
import os
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
import recover_latest_forecasts as recovery
from forecast_write_lease import ForecastWriteBusy, forecast_write_lease
from long_term_recovery_io import key_tuple
from recap_weather_state import (
    RecapWeatherState,
    WeatherGeneration,
    WeatherNotReady,
    WeatherReadRequest,
    api_weather_backend,
)


class Config:
    def __init__(
        self, models=("LR_Base", "GBT"), months=None, lead=0, day=10, horizon="month", fixed=None
    ):
        self.models, self.months, self.lead, self.day, self.horizon = (
            models,
            months or {},
            lead,
            day,
            horizon,
        )
        self.fixed = fixed
        self.dependencies = {}

    def get_models_to_run(self):
        return self.models

    def get_model_execution_order(self):
        return self.models

    def get_operational_issue_day(self):
        return self.day

    def get_forecast_months(self, model_name):
        return self.months.get(model_name, list(range(1, 13)))

    def get_operational_month_lead_time(self):
        return self.lead

    def get_horizon_type(self):
        return self.horizon

    def get_calendar_month_adjustment(self):
        return self.horizon == "month"

    def get_target_start_month(self):
        return self.fixed[0] if self.fixed else None

    def get_target_end_month(self):
        return self.fixed[1] if self.fixed else None

    def get_forecast_horizon_months(self):
        return 3

    def get_model_dependencies(self):
        return self.dependencies


class Client:
    def __init__(self, rows=()):
        self.rows = {key_tuple(row): copy.deepcopy(row) for row in rows}
        self.writes = []
        self.fail_model = None
        self.corrupt_model = None

    def read_long_term_forecasts(self, **query):
        if query["model"] == self.fail_model:
            raise RuntimeError("synthetic API outage")
        rows = [
            r
            for r in self.rows.values()
            if r["model_type"] == query["model"]
            and r["code"] == query["code"]
            and r["date"] == query["start_date"]
            and r["horizon_type"] == query["horizon_type"]
            and r["horizon_value"] == query["horizon_value"]
        ]
        return pd.DataFrame(copy.deepcopy(rows[query["skip"] : query["skip"] + query["limit"]]))

    def write_long_forecasts(self, rows):
        self.writes.extend(copy.deepcopy(rows))
        for row in rows:
            stored = copy.deepcopy(row)
            if stored["model_type"] == self.corrupt_model:
                stored["q"] += 1
            self.rows[key_tuple(row)] = stored
        return len(rows)


def key(config, model="GBT", issue="2026-11-10", code="90001"):
    return recovery.expected_key(config, model, dt.date.fromisoformat(issue), code)


def run(
    tmp_path,
    config,
    client,
    compute=None,
    reference="2026-11-18",
    modes=("month_0",),
    factory=None,
    excluded_issue_dates=(),
):
    path = tmp_path / "fresh.json"
    calls = []

    def calculate(conf, model, issue, codes, writer):
        calls.append((model, issue, codes))
        records = [
            dict(key(conf, model, issue.isoformat(), code), flag=1, **{f"Q_{model}": 12.0})
            for code in codes
        ]
        return writer(
            forecast_df=pd.DataFrame(records),
            model_name=model,
            horizon_type=conf.get_horizon_type(),
            horizon_value=conf.lead,
        )

    result = recovery.run_latest(
        reference,
        modes,
        ["90001"],
        client,
        path,
        config_factory=factory or (lambda mode: config),
        compute=compute or calculate,
        excluded_issue_dates=excluded_issue_dates,
    )
    return result, json.loads(path.read_text()), calls


@pytest.mark.parametrize(
    "ref,day,months,expected",
    [
        ("2026-11-18", 25, [11, 10], "2026-10-25"),
        ("2026-01-05", 10, list(range(1, 13)), "2025-12-10"),
        ("2024-02-29", 31, [2], "2024-02-29"),
        ("2026-11-18", 25, [12], "2025-12-25"),
    ],
)
def test_latest_selector_never_selects_future(ref, day, months, expected):
    assert recovery.latest_issue(ref, day, months).isoformat() == expected


def test_latest_healthy_does_not_backfill_old_gap(tmp_path):
    config = Config(models=("GBT",))
    client = Client([dict(key(config), flag=0, q=10.0)])
    result, handoff, calls = run(tmp_path, config, client)
    assert not result["errors"] and not calls and not client.writes and handoff["scopes"] == []


def test_latest_excludes_one_models_current_issue_without_backtracking(tmp_path):
    config = Config(months={"LR_Base": [10]})
    client = Client([dict(key(config), flag=1, q=10.0)])
    client.fail_model = "GBT"
    result, handoff, calls = run(
        tmp_path, config, client, excluded_issue_dates=[dt.date(2026, 11, 10)]
    )

    assert result["recovered"] == 1 and not result["errors"]
    assert calls == [("LR_Base", dt.date(2026, 10, 10), ["90001"])]
    assert [row["date"] for row in client.writes] == ["2026-10-10"]
    assert [scope["date"] for scope in handoff["scopes"]] == ["2026-10-10"]


def test_existing_recovered_row_retries_pp_without_compute(tmp_path):
    config = Config(models=("GBT",))
    client = Client([dict(key(config), flag=1, q=10.0)])
    for _ in range(2):
        result, handoff, calls = run(tmp_path, config, client)
        assert not result["errors"] and not calls
        assert handoff["scopes"][0]["triggers"] == [key(config)]
    assert not client.writes


def test_absent_and_failed_keys_recover_and_preserve_observation(tmp_path):
    config = Config()
    client = Client([dict(key(config), flag=2, q_obs=9.0)])
    result, handoff, calls = run(tmp_path, config, client)
    assert not result["errors"] and result["recovered"] == 2
    assert [c[0] for c in calls] == ["LR_Base", "GBT"]
    assert len(handoff["scopes"][0]["triggers"]) == 2
    assert client.rows[key_tuple(key(config))]["q_obs"] == 9.0
    assert all(r["flag"] == 1 for r in client.writes)


def test_independent_member_dates_and_outside_window(tmp_path):
    config = Config(months={"GBT": [10], "LR_Base": [9]})
    result, handoff, calls = run(tmp_path, config, Client())
    assert result["blocked"] == 1 and not result["errors"]
    assert calls[0][1] == dt.date(2026, 10, 10)
    assert [s["date"] for s in handoff["scopes"]] == ["2026-10-10"]


def test_quantile_only_healthy_is_never_overwritten(tmp_path):
    config = Config(models=("GBT",))
    client = Client([dict(key(config), flag=0, q75=19.0)])
    _, _, calls = run(tmp_path, config, client)
    assert not calls and not client.writes


def test_healthy_arrives_during_compute_is_protected(tmp_path):
    config = Config(models=("GBT",))
    client = Client()

    def calculate(conf, model, issue, codes, writer):
        client.rows[key_tuple(key(config))] = dict(key(config), flag=0, q=99.0)
        return writer(
            forecast_df=pd.DataFrame([dict(key(config), flag=1, Q_GBT=12.0)]),
            model_name=model,
            horizon_type="month",
            horizon_value=0,
        )

    result, handoff, _ = run(tmp_path, config, client, calculate)
    assert not result["errors"] and not client.writes and not handoff["scopes"]


def test_partial_delivery_finalizes_verified_only_and_restarts(tmp_path):
    config = Config()
    client = Client()
    client.corrupt_model = "GBT"
    result, handoff, _ = run(tmp_path, config, client)
    assert result["errors"] and result["recovered"] == 1
    assert {k["model_type"] for k in handoff["scopes"][0]["triggers"]} == {"LR_Base"}
    client.corrupt_model = None
    result, handoff, calls = run(tmp_path, config, client)
    assert (
        not calls and not result["errors"]
    )  # API current flag1 state is authoritative on restart.
    assert len(handoff["scopes"][0]["triggers"]) == 2


def test_later_member_read_failure_does_not_shrink_source_authorization(tmp_path):
    config = Config()
    client = Client([dict(key(config, "LR_Base"), flag=1, q=12.0)])
    client.fail_model = "GBT"
    result, handoff, _ = run(tmp_path, config, client)
    assert result["errors"]
    assert {k["model_type"] for k in handoff["scopes"][0]["sources"]} == {"LR_Base", "GBT"}


def test_missing_declared_mode_does_not_block_valid_mode(tmp_path):
    config = Config(models=("GBT",))

    def factory(mode):
        if mode == "missing":
            raise FileNotFoundError("synthetic missing configuration")
        return config

    result, handoff, calls = run(
        tmp_path, config, Client(), modes=("monthly", "missing", "month_0"), factory=factory
    )
    assert result["errors"] and result["recovered"] == 1 and calls
    assert handoff["scopes"]


def test_dependency_healthy_in_api_avoids_recomputation(tmp_path):
    config = Config()
    config.dependencies = {"GBT": ["LR_Base"]}
    client = Client([dict(key(config, "LR_Base"), flag=0, q=12.0)])
    result, _, calls = run(tmp_path, config, client)
    assert not result["errors"] and [c[0] for c in calls] == ["GBT"]


@pytest.mark.parametrize("dependency_state", ["absent", "unhealthy", "read_error", "second_bad"])
def test_dependency_failure_isolates_station_and_preserves_sources(
    tmp_path, monkeypatch, dependency_state
):
    config = Config()
    dependencies = ["LR_SM", "LR_SM_DT"] if dependency_state == "second_bad" else ["LR_SM"]
    config.dependencies = {"GBT": dependencies}
    bad_key = key(config, code="90001")
    good_key = key(config, code="90002")
    rows = [dict(bad_key, flag=2, q=None)]
    # A recovered independent member keeps A's complete source authorization visible.
    rows.extend(
        dict(key(config, "LR_Base", code=code), flag=1 if code == "90001" else 0, q=10.0)
        for code in ("90001", "90002")
    )
    rows.extend(dict(key(config, dep, code="90002"), flag=0, q=10.0) for dep in dependencies)
    if dependency_state == "unhealthy":
        rows.append(dict(key(config, "LR_SM"), flag=2, q=None))
    if dependency_state == "second_bad":
        rows.append(dict(key(config, "LR_SM"), flag=0, q=10.0))
    client = Client(rows)
    before = copy.deepcopy(client.rows)
    read = client.read_long_term_forecasts

    def read_dependency(**query):
        if (
            dependency_state == "read_error"
            and query["model"] == "LR_SM"
            and query["code"] == "90001"
        ):
            raise RuntimeError("synthetic dependency read failure")
        return read(**query)

    monkeypatch.setattr(client, "read_long_term_forecasts", read_dependency)
    calls = []

    def compute(conf, model, issue, codes, writer):
        calls.append((model, codes))
        return writer(
            forecast_df=pd.DataFrame([dict(good_key, flag=1, Q_GBT=12.0)]),
            model_name=model,
            horizon_type="month",
            horizon_value=0,
        )

    path = tmp_path / "handoff.json"
    result = recovery.run_latest(
        "2026-11-18",
        ["month_0"],
        ["90001", "90002"],
        client,
        path,
        config_factory=lambda mode: config,
        compute=compute,
    )
    assert calls == [("GBT", ["90002"])]
    assert result["recovered"] == 1 and len(result["errors"]) == 1
    assert int(bool(result["errors"])) == 1  # CLI nonzero-exit contract.
    assert client.rows[key_tuple(bad_key)] == before[key_tuple(bad_key)]
    assert [key_tuple(row) for row in client.writes] == [key_tuple(good_key)]
    assert client.rows[key_tuple(good_key)]["q"] == 12.0
    scopes = {scope["code"]: scope for scope in json.loads(path.read_text())["scopes"]}
    assert scopes["90002"]["triggers"] == [good_key]
    assert bad_key in scopes["90001"]["sources"]
    assert bad_key not in scopes["90001"]["triggers"]


def test_no_dependency_ready_station_never_computes(tmp_path):
    config = Config(models=("GBT",))
    config.dependencies = {"GBT": ["LR_Base"]}
    result, handoff, calls = run(tmp_path, config, Client())
    assert result["errors"] and not calls and not result["recovered"]
    assert handoff["scopes"] == []


def test_wrong_computed_interval_is_rejected_before_writes(tmp_path):
    config = Config(models=("GBT",))
    client = Client()

    def compute(conf, model, issue, codes, writer):
        return writer(
            forecast_df=pd.DataFrame(
                [dict(key(config), flag=1, Q_GBT=12.0, valid_to="2026-11-29")]
            ),
            model_name=model,
            horizon_type="month",
            horizon_value=0,
        )

    result, _, _ = run(tmp_path, config, client, compute)
    assert result["errors"] and not client.writes


def test_expected_dates_calendar_and_fixed_season():
    assert key(Config(lead=2), issue="2026-12-10")["valid_from"] == "2027-02-01"
    season = key(Config(horizon="season", fixed=(11, 2)), issue="2026-01-10")
    assert (season["valid_from"], season["valid_to"]) == ("2026-11-01", "2027-02-28")
    quarter = key(Config(horizon="quarter", lead=1), issue="2026-12-10")
    assert (quarter["valid_from"], quarter["valid_to"]) == ("2027-01-01", "2027-03-31")


def test_quarter_handoff_requires_independently_current_quarter(tmp_path):
    configs = {f"month_{lead}": Config(models=("GBT",), lead=lead, day=25) for lead in (1, 2, 3)}
    configs["quarter"] = Config(
        models=("LR_Base",), lead=1, day=25, horizon="quarter", months={"LR_Base": [3, 6, 9, 12]}
    )
    rows = [
        dict(key(conf, conf.models[0], "2026-09-25"), flag=1 if mode == "month_1" else 0, q=12.0)
        for mode, conf in configs.items()
    ]
    client = Client(rows)
    result, handoff, calls = run(
        tmp_path,
        configs["month_1"],
        client,
        reference="2026-10-18",
        modes=tuple(configs),
        factory=configs.__getitem__,
    )
    assert not result["errors"] and not calls
    quarters = [scope for scope in handoff["scopes"] if scope["horizon_type"] == "quarter"]
    assert len(quarters) == 1 and len(quarters[0]["sources"]) == 4
    result, handoff, _ = run(
        tmp_path, configs["month_1"], client, modes=tuple(configs), factory=configs.__getitem__
    )
    assert result["blocked"] == 1
    assert not any(scope["horizon_type"] == "quarter" for scope in handoff["scopes"])
    assert all(scope["date"] == "2026-10-25" for scope in handoff["scopes"])


def test_existing_single_model_default_writer_and_recovery_seam(monkeypatch):
    import run_forecast as runner

    class MinimalConfig(Config):
        all_paths = {"GBT": "/synthetic/model/GBT"}

        def get_model_specific_config(self, model_name):
            return {"general_config": {"model_type": "synthetic"}, "path_config": {}}

        def get_data_dependencies(self, model_name):
            return {"Discharge": 0}

        def get_output_path(self, model_name):
            return "/synthetic/output"

    monkeypatch.setattr(
        runner, "check_valid_forecast_issue_date", lambda **kwargs: pd.Timestamp("2026-11-10")
    )
    monkeypatch.setattr(runner, "post_process_lt_forecast", lambda **kwargs: kwargs["raw_forecast"])
    default, recovery_calls = [], []

    def ordinary(**kwargs):
        default.append(kwargs)
        return True

    def recovery_writer(**kwargs):
        recovery_calls.append(kwargs)
        return True

    monkeypatch.setattr(runner, "save_forecast", ordinary)
    arguments = dict(
        data_interface=None,
        forecast_configs=MinimalConfig(models=("GBT",)),
        model_name="GBT",
        temporal_data=pd.DataFrame(),
        static_data=pd.DataFrame(),
        offset_base=0,
        offset_discharge=1,
        station_codes=["90001"],
    )
    runner.run_single_model(**arguments)
    runner.run_single_model(**arguments, forecast_writer=recovery_writer)
    assert len(default) == len(recovery_calls) == 1
    assert default[0]["horizon_type"] == recovery_calls[0]["horizon_type"] == "month"
    assert default[0]["horizon_value"] == recovery_calls[0]["horizon_value"] == 0


def test_recovery_cli_starts_in_fresh_application_process():
    app_dir = Path(__file__).resolve().parents[1]
    env = os.environ.copy()
    env["SAPPHIRE_TEST_ENV"] = "True"
    env.pop("ieasyhydroforecast_env_file_path", None)
    result = subprocess.run(
        [sys.executable, "recover_latest_forecasts.py", "--help"],
        cwd=app_dir,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "--forecast-date" in result.stdout
    assert "--handoff" in result.stdout


EXACT_ISSUE = dt.date(2026, 12, 10)
CLI_REFERENCE = EXACT_ISSUE + dt.timedelta(days=2)


def _weather_request(issue=EXACT_ISSUE, *, stations=None):
    return WeatherReadRequest(
        issue, issue - dt.timedelta(days=1), issue + dt.timedelta(days=11), stations
    )


class LeasedClient(Client):
    def __init__(self, rows=()):
        super().__init__(rows)
        self.active = False
        self.reads = []

    @contextmanager
    def lease(self):
        assert not self.active
        self.active = True
        try:
            yield
        finally:
            self.active = False

    def read_long_term_forecasts(self, **query):
        assert self.active
        self.reads.append(query)
        return super().read_long_term_forecasts(**query)

    def write_long_forecasts(self, rows):
        assert self.active
        return super().write_long_forecasts(rows)


def _exact_records(config, model, issue, codes, writer):
    return writer(
        forecast_df=pd.DataFrame(
            [
                dict(key(config, model, issue.isoformat(), code), flag=1, **{f"Q_{model}": 12.0})
                for code in codes
            ]
        ),
        model_name=model,
        horizon_type=config.get_horizon_type(),
        horizon_value=config.lead,
    )


@pytest.fixture
def exact_run(monkeypatch):
    monkeypatch.setenv("SAPPHIRE_TEST_ENV", "false")
    monkeypatch.setenv("SAPPHIRE_API_ENABLED", "true")
    monkeypatch.setenv("LT_FAILED_ISSUE_RECOVERY_ENABLED", "true")

    def run(
        config,
        client,
        plan,
        *,
        issue=EXACT_ISSUE,
        compute=_exact_records,
        weather_request=None,
        reference_date=None,
    ):
        return recovery.run_exact_issue(
            issue,
            plan,
            client,
            lease=client.lease(),
            permitted_modes=["month_0", "monthly"],
            weather_request=weather_request,
            reference_date=reference_date,
            config_factory=lambda _: config,
            compute=compute,
        )

    return run


def test_exact_month_zero_protects_healthy_and_reports_verified_source_keys(exact_run, monkeypatch):
    config = Config(models=("GBT",), months={"GBT": [12]})
    current = dict(key(config, "GBT", EXACT_ISSUE.isoformat(), "90001"), flag=0, q=7.0)
    older = dict(key(config, "GBT", "2026-11-10", "90002"), flag=0, q=99.0)
    failed = dict(key(config, "GBT", EXACT_ISSUE.isoformat(), "90002"), flag=2, q_obs=11.0)
    client = LeasedClient([current, older, failed])

    def forbidden(*args, **kwargs):
        raise AssertionError("Exact execution must not use the latest selector or v1 handoff")

    monkeypatch.setattr(recovery, "latest_issue", forbidden)
    monkeypatch.setattr(recovery, "_handoff", forbidden)
    result = exact_run(config, client, {"month_0": {"GBT": ["90001", "90002"]}})

    assert result["status"] == "complete", result
    assert (result["protected"], result["recovered"]) == (1, 1)
    assert [source["code"] for source in result["verified_sources"]] == ["90001", "90002"]
    assert [row["code"] for row in client.writes] == ["90002"]
    assert client.writes[0]["flag"] == 1
    assert client.writes[0]["q_obs"] == 11.0
    assert client.rows[key_tuple(current)] == current
    assert client.rows[key_tuple(older)] == older
    assert all(
        query["start_date"] == query["end_date"] == EXACT_ISSUE.isoformat()
        for query in client.reads
    )


@pytest.mark.parametrize(
    "issue,plan,expected",
    [
        (dt.date(2026, 12, 11), {"month_0": {"GBT": ["90001"]}}, "not due"),
        (dt.date(2026, 11, 10), {"month_0": {"GBT": ["90001"]}}, "not due"),
        (EXACT_ISSUE, {"month_0": {"LR_Base": ["90001"]}}, "raw member"),
        (EXACT_ISSUE, {"month_1": {"GBT": ["90001"]}}, "Unsupported exact recovery mode"),
        (EXACT_ISSUE, {"monthly": {"GBT": ["90001"]}}, "Unsupported exact recovery mode"),
        (EXACT_ISSUE, {"month_0": {"GBT": []}}, "station scope"),
    ],
)
def test_invalid_exact_plan_makes_no_api_requests(exact_run, issue, plan, expected):
    config = Config(models=("GBT",), months={"GBT": [12]})
    client = LeasedClient()
    with pytest.raises(ValueError, match=expected):
        exact_run(config, client, plan, issue=issue)
    assert not client.reads and not client.writes


def test_exact_schedule_clamps_declared_day_into_the_actual_month(exact_run):
    config = Config(models=("GBT",), months={"GBT": [2]}, day=31)
    client = LeasedClient()
    result = exact_run(config, client, {"month_0": {"GBT": ["90001"]}}, issue=dt.date(2028, 2, 29))
    assert result["status"] == "complete"
    assert client.writes[0]["date"] == "2028-02-29"


@pytest.mark.parametrize(
    ("reference", "issue", "day", "months"),
    [
        ("2026-12-05", "2026-12-05", 10, [12]),
        ("2026-12-10", "2026-12-10", 10, [12]),
        ("2026-12-15", "2026-12-10", 10, [12]),
        ("2028-03-01", "2028-02-29", 31, [2]),
    ],
)
def test_exact_scheduled_scope_writes_only_effective_issue(
    exact_run, reference, issue, day, months
):
    config = Config(models=("GBT",), months={"GBT": months}, day=day)
    client = LeasedClient()
    plan = {"month_0": {"GBT": ["090001"]}}

    result = exact_run(
        config,
        client,
        plan,
        issue=dt.date.fromisoformat(issue),
        reference_date=dt.date.fromisoformat(reference),
    )

    assert result["status"] == "complete", result
    assert [(row["date"], row["code"]) for row in client.writes] == [(issue, "90001")]
    assert {(q["start_date"], q["end_date"], q["code"]) for q in client.reads} == {
        (issue, issue, "90001")
    }


@pytest.mark.parametrize(
    ("reference", "issue", "months"),
    [
        ("2026-12-04", "2026-12-04", [12]),
        ("2026-12-16", "2026-12-10", [12]),
        ("2026-12-08", "2026-12-10", [12]),
        ("2026-12-12", "2026-12-12", [12]),
        ("2026-12-10", "2026-12-10", [11]),
    ],
)
def test_exact_scheduled_scope_rejects_unauthorized_date_pair(exact_run, reference, issue, months):
    config = Config(models=("GBT",), months={"GBT": months})
    client = LeasedClient()

    with pytest.raises(ValueError, match="Requested issue is not due"):
        exact_run(
            config,
            client,
            {"month_0": {"GBT": ["90001"]}},
            issue=dt.date.fromisoformat(issue),
            reference_date=dt.date.fromisoformat(reference),
        )

    assert not client.reads and not client.writes


@pytest.fixture
def exact_cli(monkeypatch, tmp_path):
    import data_interface
    import lt_recovery
    import setup_library

    config = Config(models=("GBT",), months={"GBT": [12]})
    current = dict(key(config, "GBT", EXACT_ISSUE.isoformat(), "90001"), flag=0, q=7.0)
    client = Client([current])
    route = "http://test.invalid:8000"
    backend = api_weather_backend(route)
    station_path = tmp_path / "stations.json"
    station_path.write_text(json.dumps({"stationsID": {"090001": {}, "90002": {}, "90003": {}}}))
    monkeypatch.setenv("SAPPHIRE_TEST_ENV", "false")
    monkeypatch.setenv("SAPPHIRE_API_ENABLED", "true")
    monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", "recap")
    monkeypatch.setenv("SAPPHIRE_API_URL", route)
    monkeypatch.setenv("SAPPHIRE_ML_IMPUTE_LAST_WEATHER_DAY", "true")
    monkeypatch.setenv("LT_FAILED_ISSUE_RECOVERY_ENABLED", "true")
    monkeypatch.setenv("ieasyhydroforecast_available_ML_models", "TFT")
    monkeypatch.setenv("ieasyhydroforecast_ml_long_term_supported_modes", "month_0")
    monkeypatch.setenv("ieasyforecast_configuration_path", str(tmp_path))
    monkeypatch.setenv("ieasyforecast_config_file_station_selection", station_path.name)
    monkeypatch.setenv("ieasyforecast_intermediate_data_path", str(tmp_path))
    monkeypatch.setenv("SAPPHIRE_RECAP_WEATHER_ISSUE_DATE", CLI_REFERENCE.isoformat())
    end = CLI_REFERENCE + dt.timedelta(days=10)
    monkeypatch.setenv("SAPPHIRE_RECAP_WEATHER_LAST_DAY", end.isoformat())
    monkeypatch.setattr(setup_library, "load_environment", lambda: print("local config loaded"))
    monkeypatch.setattr(lt_recovery, "_default_config_factory", lambda mode: config)
    monkeypatch.setattr(lt_recovery, "build_postprocessing_client", lambda: client)

    def create_preprocessing_client(kind):
        assert kind == "preprocessing"
        return SimpleNamespace(base_url=route)

    monkeypatch.setattr(data_interface, "_api_client", create_preprocessing_client)

    def publish(*, generation_backend=backend, last_day=end):
        generation = WeatherGeneration(
            CLI_REFERENCE,
            dt.datetime.combine(CLI_REFERENCE, dt.time(0), dt.UTC),
            CLI_REFERENCE - dt.timedelta(days=1),
            last_day,
            frozenset({"weather"}),
            f"{generation_backend}.test",
        )
        with RecapWeatherState(tmp_path).writer() as writer:
            writer.begin(generation)
            writer.publish(generation)

    def forbidden(*args, **kwargs):
        raise AssertionError("Unexpected execution")

    monkeypatch.setattr(recovery, "run_latest", forbidden)
    monkeypatch.setattr(recovery, "_compute", forbidden)

    def invoke(*, mode="month_0", member="GBT", issue=EXACT_ISSUE):
        monkeypatch.setattr(
            sys,
            "argv",
            [
                "recover_latest_forecasts.py",
                "--exact",
                "--forecast-date",
                CLI_REFERENCE.isoformat(),
                "--issue-date",
                issue.isoformat(),
                "--mode",
                mode,
                "--member",
                member,
                "--stations",
                "090001",
                "90002",
            ],
        )
        return recovery.main()

    return SimpleNamespace(
        invoke=invoke, client=client, publish=publish, backend=backend, station_path=station_path
    )


def test_exact_cli_verified_healthy_and_repaired_keys_under_weather_and_write_locks(
    exact_cli, monkeypatch, capsys
):
    exact_cli.publish()

    def compute(
        config, model, issue, codes, writer, cache, *, exact, weather_request, reference_date
    ):
        assert exact and model == "GBT" and issue == EXACT_ISSUE and reference_date == CLI_REFERENCE
        assert codes == ["90002"]  # The configured padded alias was already healthy.
        assert weather_request.station_codes == ("090001", "90002")
        with pytest.raises(ForecastWriteBusy), forecast_write_lease(required=True, wait=False):
            pytest.fail("The raw forecast writer lease must still be held")
        # Re-enter using the same shared lock that DataInterfaceDB takes for its input recheck.
        with weather_request.reader(reference_date, backend=exact_cli.backend):
            return _exact_records(config, model, issue, codes, writer)

    monkeypatch.setattr(recovery, "_compute", compute)
    assert exact_cli.invoke() == 0
    output = capsys.readouterr()
    result = json.loads(output.out)
    assert "local config loaded" in output.err
    assert result["status"] == "complete"
    assert (result["reference_date"], result["issue_date"]) == (
        CLI_REFERENCE.isoformat(),
        EXACT_ISSUE.isoformat(),
    )
    assert (result["protected"], result["recovered"]) == (1, 1)
    assert [source["code"] for source in result["verified_sources"]] == ["90001", "90002"]
    assert [(row["code"], row["date"]) for row in exact_cli.client.writes] == [
        ("90002", EXACT_ISSUE.isoformat())
    ]


@pytest.mark.parametrize("problem", ["missing", "backend", "short", "busy"])
def test_exact_cli_weather_and_writer_contention_are_pending(exact_cli, problem, capsys):
    if problem == "backend":
        exact_cli.publish(generation_backend=api_weather_backend("http://wrong.invalid:8000"))
    elif problem == "short":
        exact_cli.publish(last_day=CLI_REFERENCE + dt.timedelta(days=9))
    elif problem == "busy":
        exact_cli.publish()
        with forecast_write_lease(required=True, wait=False):
            assert exact_cli.invoke() == 3

    if problem != "busy":
        assert exact_cli.invoke() == 3
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "pending" and result["pending"] and not result["verified_sources"]
    assert not exact_cli.client.writes


@pytest.mark.parametrize("problem", ["binding", "coverage", "member", "issue", "alias", "station"])
def test_exact_cli_rejects_invalid_scope_before_forecast_reads(
    exact_cli, problem, monkeypatch, capsys
):
    def forbidden_read(**kwargs):
        pytest.fail("Invalid scope must be rejected before reading forecasts")

    monkeypatch.setattr(exact_cli.client, "read_long_term_forecasts", forbidden_read)
    options = {}
    if problem == "binding":
        monkeypatch.delenv("SAPPHIRE_RECAP_WEATHER_ISSUE_DATE")
    elif problem == "coverage":
        monkeypatch.setenv("SAPPHIRE_RECAP_WEATHER_LAST_DAY", CLI_REFERENCE.isoformat())
    elif problem == "member":
        options["member"] = "LR_Base"
    elif problem == "issue":
        options["issue"] = CLI_REFERENCE
    elif problem == "alias":
        exact_cli.station_path.write_text(json.dumps({"stationsID": ["090001", "90001", "90002"]}))
    elif problem == "station":
        exact_cli.station_path.write_text(json.dumps({"stationsID": ["090001"]}))

    assert exact_cli.invoke(**options) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "error" and result["errors"] and not result["verified_sources"]


def test_default_latest_cli_rejects_exact_scope_options(exact_cli, monkeypatch):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "recover_latest_forecasts.py",
            "--forecast-date",
            CLI_REFERENCE.isoformat(),
            "--handoff",
            "latest.json",
            "--stations",
            "090001",
        ],
    )
    with pytest.raises(SystemExit) as error:
        recovery.main()
    assert error.value.code == 2


def test_exact_dependency_and_incomplete_result_leave_unverified_keys_pending(exact_run):
    config = Config()
    config.dependencies = {"GBT": ["LR_Base"]}
    client = LeasedClient(
        [
            dict(key(config, "LR_Base", EXACT_ISSUE.isoformat(), "90001"), flag=0, q=1.0),
            dict(key(config, "LR_Base", "2026-11-10", "90002"), flag=0, q=1.0),
            dict(key(config, "LR_Base", EXACT_ISSUE.isoformat(), "90003"), flag=0, q=1.0),
        ]
    )

    def partial(config, model, issue, codes, writer):
        assert client.active
        assert codes == ["90001", "90003"]
        return _exact_records(config, model, issue, ["90001"], writer)

    plan = {"month_0": {"GBT": ["90001", "90002", "90003"]}}
    result = exact_run(config, client, plan, compute=partial)
    assert result["status"] == "pending", result
    assert [item["code"] for item in result["verified_sources"]] == ["90001"]
    assert [item["code"] for item in result["pending"]] == ["90002", "90003"]
    assert "Required members missing" in result["pending"][0]["reason"]
    assert [row["code"] for row in client.writes] == ["90001"]
    assert all(query["start_date"] == EXACT_ISSUE.isoformat() for query in client.reads)


def test_exact_unplanned_output_never_reaches_writer(exact_run):
    config = Config(models=("GBT",))
    client = LeasedClient()

    def escape(config, model, issue, codes, writer):
        return _exact_records(config, model, issue, [*codes, "90002"], writer)

    result = exact_run(config, client, {"month_0": {"GBT": ["90001"]}}, compute=escape)

    assert result["status"] == "error", result
    assert "escaped" in result["errors"][0]["reason"]
    assert not client.writes and not result["verified_sources"]


def test_exact_compute_passes_issue_and_limits_run_to_real_station_inputs(exact_run, monkeypatch):
    import __init__ as application
    import data_interface
    import run_forecast as runner

    class ForcingConfig(Config):
        def get_forcing_HRU(self):
            return "synthetic"

        def get_data_dependencies(self, model_name):
            return {"Discharge": 0, "EMCWF_Forecast": -6, "SnowMapper": 0}

    class BaseData:
        def __init__(self, station_codes):
            assert station_codes == ["90001", "90002", "90003"]

        def get_base_data(self, forcing_HRU, *, recap_weather):
            assert forcing_HRU == "synthetic"
            assert application.get_today() == pd.Timestamp(EXACT_ISSUE)
            assert recap_weather == _weather_request(stations=("90001", "90002", "90003"))
            return {
                "temporal_data": pd.DataFrame(
                    [
                        dict(
                            code=code, date=EXACT_ISSUE, discharge=3.0 if code != "90003" else None
                        )
                        for code in ("90001", "90002", "90003")
                    ]
                    + [
                        dict(
                            code=code,
                            date=EXACT_ISSUE + dt.timedelta(days=6),
                            P=20.0 if code != "90002" else None,
                            T=10.0,
                        )
                        for code in ("90001", "90002", "90003")
                    ]
                ),
                "static_data": pd.DataFrame({"code": ["90001", "90002", "90003"]}),
                "offset_date_base": -6,
                "offset_date_discharge": 0,
            }

    def run_single(
        interface, config, model, temporal, static, offset_base, offset_discharge, **kwargs
    ):
        assert isinstance(interface, BaseData)
        assert kwargs["issue_date"] == pd.Timestamp(EXACT_ISSUE)
        assert kwargs["verify_issue_date"] is True
        assert kwargs["station_codes"] == ["90001"]
        assert temporal["code"].unique().tolist() == ["90001"]
        assert static["code"].tolist() == ["90001"]
        assert (offset_base, offset_discharge) == (-6, 0)
        assert config.get_data_dependencies(model)["SnowMapper"] == 0
        return _exact_records(config, model, EXACT_ISSUE, ["90001"], kwargs["forecast_writer"])

    monkeypatch.setattr(data_interface, "DataInterfaceDB", BaseData)
    monkeypatch.setattr(runner, "run_single_model", run_single)
    original_date = application.get_today()
    config = ForcingConfig(models=("GBT",))
    healthy_row = dict(key(config, "GBT", EXACT_ISSUE.isoformat(), "90000"), flag=0, q=7.0)
    client = LeasedClient([healthy_row])
    result = exact_run(
        config,
        client,
        {"month_0": {"GBT": ["90000", "90001", "90002", "90003"]}},
        compute=None,
        weather_request=_weather_request(stations=("90000", "90001", "90002", "90003", "90099")),
    )

    assert result["status"] == "pending", result
    assert result["recovered"] == 1
    assert client.rows[key_tuple(healthy_row)] == healthy_row
    assert {key["code"] for key in result["pending"]} == {"90002", "90003"}
    assert application.get_today() == original_date


@pytest.mark.parametrize("weather_request", [None, _weather_request(dt.date(2026, 12, 9))])
def test_builtin_exact_recovery_requires_same_issue_weather_before_api(exact_run, weather_request):
    config = Config(models=("GBT",))
    client = LeasedClient()
    with pytest.raises(ValueError, match="weather request for the same issue"):
        exact_run(
            config,
            client,
            {"month_0": {"GBT": ["90001"]}},
            compute=None,
            weather_request=weather_request,
        )
    assert not client.reads and not client.writes


def test_scheduled_exact_recovery_rejects_weather_for_stored_date_when_late(exact_run):
    config = Config(models=("GBT",))
    client = LeasedClient()
    reference = EXACT_ISSUE + dt.timedelta(days=2)

    with pytest.raises(ValueError, match="weather request for the captured operating date"):
        exact_run(
            config,
            client,
            {"month_0": {"GBT": ["90001"]}},
            compute=None,
            reference_date=reference,
            weather_request=_weather_request(EXACT_ISSUE),
        )

    assert not client.reads and not client.writes


def test_builtin_exact_recovery_keeps_weather_refusal_pending(exact_run, monkeypatch):
    import data_interface
    import run_forecast as runner

    class ForcingConfig(Config):
        def get_forcing_HRU(self):
            return "synthetic"

    class BaseData:
        def __init__(self, station_codes):
            assert station_codes == ["90001"]

        def get_base_data(self, forcing_HRU, *, recap_weather):
            assert recap_weather == _weather_request(stations=("90001",))
            raise WeatherNotReady("different generation")

    def forbidden(*args, **kwargs):
        pytest.fail("Model ran after its actual weather reader refused readiness")

    monkeypatch.setattr(data_interface, "DataInterfaceDB", BaseData)
    monkeypatch.setattr(runner, "run_single_model", forbidden)
    client = LeasedClient()
    result = exact_run(
        ForcingConfig(models=("GBT",)),
        client,
        {"month_0": {"GBT": ["90001"]}},
        compute=None,
        weather_request=_weather_request(),
    )
    assert result["status"] == "pending"
    assert result["pending"][0]["reason"] == "Verified weather unavailable"
    assert not result["errors"] and not client.writes


def test_exact_returns_only_sources_that_pass_readback(exact_run):
    config = Config()
    client = LeasedClient()
    client.corrupt_model = "GBT"

    result = exact_run(config, client, {"month_0": {"GBT": ["90001"], "LR_Base": ["90001"]}})

    assert result["status"] == "error"
    assert result["recovered"] == 1
    assert [item["member"] for item in result["verified_sources"]] == ["LR_Base"]
    assert result["errors"][0]["member"] == "GBT"
    assert "read-back" in result["errors"][0]["reason"]


def test_exact_protects_existing_forecast_that_arrives_during_compute(exact_run):
    config = Config(models=("GBT",))
    client = LeasedClient()
    current = dict(key(config, "GBT", EXACT_ISSUE.isoformat()), flag=0, q=99.0)

    def arrives(config, model, issue, codes, writer):
        client.rows[key_tuple(current)] = current
        return _exact_records(config, model, issue, codes, writer)

    result = exact_run(config, client, {"month_0": {"GBT": ["90001"]}}, compute=arrives)

    assert result["status"] == "complete"
    assert result["protected"] == 1
    assert not client.writes
    assert client.rows[key_tuple(current)]["q"] == 99.0


@pytest.mark.parametrize(
    ("runoff_state", "reference_delay"),
    [
        ("canonical-stale", 0),
        ("canonical-null", 0),
        ("canonical-conflict", 0),
        ("configured-missing", 0),
        ("configured-outage", 0),
        ("canonical-conflict", 2),
    ],
)
def test_exact_padded_runoff_uses_configured_code_and_forecasts_use_canonical_keys(
    exact_run, monkeypatch, tmp_path, runoff_state, reference_delay
):
    import data_interface
    import run_forecast as runner
    from recap_weather_state import RecapWeatherState, WeatherGeneration, api_weather_backend

    class ForcingConfig(Config):
        def get_forcing_HRU(self):
            return "synthetic"

        def get_data_dependencies(self, model_name):
            return {"Discharge": 0, "EMCWF_Forecast": -6}

    as_of = EXACT_ISSUE + dt.timedelta(days=reference_delay)
    reference_date = as_of if reference_delay else None
    request = _weather_request(as_of, stations=("0042", "0043"))
    dates = pd.date_range(request.first_day, request.last_day)
    meteorology_reads = []
    runoff_reads = []

    class InputAPI:
        base_url = "http://api.example.test:8000"

        def read_meteo(self, *, code, meteo_type, skip, **kwargs):
            assert code == "0043"
            if skip:
                return pd.DataFrame()
            meteorology_reads.append(meteo_type)
            return pd.DataFrame({"code": code, "date": dates, "value": 2.0})

        def read_runoff(self, *, code, skip, **kwargs):
            assert code in {"43", "0043"}
            assert kwargs["horizon"] == "day"
            assert kwargs["end_date"] == as_of.isoformat()
            runoff_reads.append((code, skip))
            if skip:
                return pd.DataFrame()
            if code == "43":
                date = as_of
                if runoff_state == "canonical-stale":
                    date -= dt.timedelta(days=1)
                value = None if runoff_state == "canonical-null" else 4.0
            else:
                if runoff_state == "configured-outage":
                    raise OSError("Synthetic runoff API outage")
                if runoff_state == "configured-missing":
                    return pd.DataFrame()
                date, value = as_of, 3.0
            return pd.DataFrame({"date": [date], "code": [code], "discharge": [value]})

    api = InputAPI()
    monkeypatch.setenv("ieasyforecast_intermediate_data_path", str(tmp_path))
    monkeypatch.setenv("ieasyhydroforecast_models_and_scalers_path", str(tmp_path))
    monkeypatch.setenv("ieasyhydroforecast_ml_long_term_path_to_static", "static.csv")
    monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", "recap")
    monkeypatch.setattr(data_interface.sl, "load_environment", lambda: None)
    monkeypatch.setattr(data_interface, "_api_client", lambda _: api)
    pd.DataFrame({"CODE": [42, 43, 99], "LAT": [42.0, 44.0, 46.0]}).to_csv(
        tmp_path / "static.csv", index=False
    )
    state = RecapWeatherState(tmp_path)
    generation = WeatherGeneration(
        as_of,
        dt.datetime.combine(as_of, dt.time(), dt.UTC),
        request.first_day,
        request.last_day,
        frozenset({"weather"}),
        f"{api_weather_backend(api.base_url)}.synthetic",
    )
    with state.writer() as writer:
        writer.begin(generation)
        writer.publish(generation)

    def run_single(interface, config, model, temporal, static, *offsets, **kwargs):
        assert interface.station_codes == ["0043"]
        assert kwargs["issue_date"] == pd.Timestamp(EXACT_ISSUE)
        assert kwargs["station_codes"] == ["43"]
        assert temporal["code"].unique().tolist() == [43]
        assert temporal["discharge"].dropna().tolist() == [3.0]
        assert static[["code", "LAT"]].to_dict("records") == [{"code": 43, "LAT": 44.0}]
        return _exact_records(config, model, EXACT_ISSUE, ["43"], kwargs["forecast_writer"])

    monkeypatch.setattr(runner, "run_single_model", run_single)
    config = ForcingConfig()
    config.dependencies = {"GBT": ["LR_Base"]}
    current = dict(key(config, "GBT", EXACT_ISSUE.isoformat(), "42"), flag=0, q=7.0)
    dependency = dict(key(config, "LR_Base", EXACT_ISSUE.isoformat(), "43"), flag=0, q=8.0)
    older = dict(key(config, "GBT", "2026-11-10", "43"), flag=0, q=9.0)
    client = LeasedClient([current, dependency, older])
    plan = {"month_0": {"GBT": ["0042", "0043"]}}

    result = exact_run(
        config, client, plan, compute=None, weather_request=request, reference_date=reference_date
    )

    assert result["protected"] == 1
    assert {query["code"] for query in client.reads} == {"42", "43"}
    assert {query["start_date"] for query in client.reads} == {EXACT_ISSUE.isoformat()}
    assert client.rows[key_tuple(current)] == current
    assert client.rows[key_tuple(older)] == older
    assert client.rows[key_tuple(dependency)] == dependency

    if runoff_state == "configured-outage":
        assert result["status"] == "error", result
        assert result["errors"][0]["code"] == "43"
        assert "Synthetic runoff API outage" in result["errors"][0]["reason"]
        assert not client.writes and not meteorology_reads
        assert runoff_reads == [("0043", 0)]
        return

    assert meteorology_reads == ["P", "T"]
    if runoff_state == "configured-missing":
        assert result["status"] == "pending", result
        assert not result["errors"] and not client.writes
        assert [source["code"] for source in result["verified_sources"]] == ["42"]
        assert [source["code"] for source in result["pending"]] == ["43"]
        assert result["pending"][0]["reason"] == "Required inputs or result missing"
        assert runoff_reads == [("0043", 0)]
        return

    assert result["status"] == "complete", result
    assert result["recovered"] == 1
    assert [source["code"] for source in result["verified_sources"]] == ["42", "43"]
    assert [(row["date"], row["code"]) for row in client.writes] == [
        (EXACT_ISSUE.isoformat(), "43")
    ]
    assert runoff_reads == [("0043", 0), ("0043", 1)]

    def unexpected_input_read(_):
        pytest.fail("Healthy exact recovery must not reopen the input data interface")

    monkeypatch.setattr(data_interface, "_api_client", unexpected_input_read)
    writes = copy.deepcopy(client.writes)
    replay = exact_run(
        config, client, plan, compute=None, weather_request=request, reference_date=reference_date
    )
    assert replay["status"] == "complete", replay
    assert (replay["protected"], replay["recovered"]) == (2, 0)
    assert replay["verified_sources"] == result["verified_sources"]
    assert client.writes == writes


@pytest.mark.parametrize(
    "members",
    [
        {"GBT": ["0043", "43"]},
        {"GBT": ["0043"], "LR_Base": ["43"]},
    ],
)
def test_exact_conflicting_aliases_fail_before_any_api_read(exact_run, members):
    client = LeasedClient()
    with pytest.raises(ValueError, match="Conflicting input aliases"):
        exact_run(Config(), client, {"month_0": members})
    assert not client.reads and not client.writes
