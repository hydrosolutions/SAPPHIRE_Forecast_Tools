"""Offline regression tests for explicitly deferred, exact-issue DAY forecasts."""

import json
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest
import recover_failed_forecasts as recovery
from forecast_write_lease import ForecastWriteBusy, forecast_write_lease
from recap_weather_state import RecapWeatherState, WeatherGeneration, api_weather_backend

ISSUE = date(2020, 3, 12)
STATIONS = ["901", "902", "903", "904"]
MODELS = ["TFT"]
TARGETS = pd.date_range(pd.Timestamp(ISSUE) + pd.Timedelta(days=1), periods=11)
WEATHER_URL = "http://test.invalid:8000"


def _configure_exact_cli(monkeypatch, tmp_path):
    import forecast_library

    monkeypatch.setenv("SAPPHIRE_TEST_ENV", "false")
    monkeypatch.setenv("SAPPHIRE_API_ENABLED", "true")
    monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", "recap")
    monkeypatch.setenv("SAPPHIRE_RECAP_WEATHER_ISSUE_DATE", ISSUE.isoformat())
    monkeypatch.setenv("ieasyforecast_intermediate_data_path", str(tmp_path))
    monkeypatch.setattr(
        forecast_library,
        "_get_preprocessing_client",
        lambda: SimpleNamespace(base_url=WEATHER_URL),
        raising=False,
    )


def _publish_weather(tmp_path, issue=ISSUE, *, url=WEATHER_URL):
    state = RecapWeatherState(tmp_path)
    generation = WeatherGeneration(
        issue,
        datetime.combine(issue, datetime.min.time(), UTC),
        issue - timedelta(days=1),
        issue + timedelta(days=11),
        frozenset({"weather"}),
        f"{api_weather_backend(url)}.{issue.isoformat()}",
    )
    with state.writer() as writer:
        writer.begin(generation)
        writer.publish(generation)
    return state


def _api_rows(frame, code):
    return pd.DataFrame(
        {
            "code": code,
            "date": ISSUE.isoformat(),
            "target": frame["date"].dt.strftime("%Y-%m-%d"),
            "horizon_type": "day",
            "model_type": "TFT",
            "flag": 4,
            "q05": frame["Q5"],
            "q25": frame["Q25"],
            "forecasted_discharge": frame["Q50"],
            "q75": frame["Q75"],
            "q95": frame["Q95"],
        }
    )


@pytest.fixture
def late_backend(monkeypatch):
    import recalculate_nan_forecasts as rnf

    monkeypatch.setenv("SAPPHIRE_TEST_ENV", "false")
    monkeypatch.setenv("SAPPHIRE_API_ENABLED", "true")
    monkeypatch.setenv("ML_FAILED_ISSUE_RECOVERY_ENABLED", "true")
    monkeypatch.setenv("ieasyhydroforecast_run_ML_models", "true")
    monkeypatch.setenv("ieasyhydroforecast_available_ML_models", "TFT")
    monkeypatch.setattr(rnf, "SAPPHIRE_API_AVAILABLE", True)
    monkeypatch.setattr(rnf, "get_permitted_station_codes", lambda: set(STATIONS))
    monkeypatch.setattr(
        rnf,
        "SapphirePostprocessingClient",
        lambda **_: SimpleNamespace(readiness_check=lambda: True),
    )

    persisted = {}
    waiting = set()
    written = []

    def read(client, api_model_type, issue_date, code):
        assert issue_date == ISSUE.isoformat()
        assert api_model_type == "TFT"
        assert code in STATIONS
        return persisted.get(code, pd.DataFrame())

    def compute(candidate, timeout_seconds):
        code = candidate["code"]
        assert candidate["issue_date"] == ISSUE.isoformat()
        assert candidate["same_day_weather"] is True
        assert timeout_seconds > 0
        if code in waiting:
            raise rnf.RecoveryInputsPending("Required forecast inputs are incomplete")
        return pd.DataFrame(
            {
                "code": code,
                "date": TARGETS,
                "forecast_date": pd.Timestamp(ISSUE),
                "flag": 4,
                **{f"Q{q}": float(q) for q in range(5, 100, 5)},
            }
        )

    def write(frame, horizon, model):
        assert horizon == "day"
        assert model == "TFT"
        code = frame["code"].unique().item()
        assert code not in persisted
        written.append(code)
        persisted[code] = _api_rows(frame, code)
        return True

    monkeypatch.setattr(rnf, "read_unit_for_recovery_preview", read)
    monkeypatch.setattr(rnf, "compute_recovery_unit", compute)
    monkeypatch.setattr(rnf, "_write_ml_forecast_to_api", write)
    return recovery.Backend(rnf), waiting, written, persisted


def test_exact_issue_recovers_more_than_three_absent_daily_units(late_backend, tmp_path):
    backend, _, written, persisted = late_backend

    result = recovery.run_late_weather_recovery(
        ISSUE, MODELS, STATIONS, execute=True, audit_dir=tmp_path, backend=backend
    )

    assert result["status"] == "complete"
    assert result["issue_date"] == ISSUE.isoformat()
    assert result["counts"]["verified"] == len(STATIONS)
    assert set(written) == set(STATIONS)
    assert backend.allow_absent is False
    assert backend.same_day_weather is False
    assert all(len(frame) == 11 for frame in persisted.values())


def test_pending_inputs_resume_without_touching_healthy_units(late_backend, tmp_path):
    backend, waiting, written, persisted = late_backend
    waiting.add(STATIONS[0])

    def run():
        return recovery.run_late_weather_recovery(
            ISSUE, MODELS, STATIONS, execute=True, audit_dir=tmp_path, backend=backend
        )

    pending = run()
    assert pending["status"] == "pending"
    assert pending["counts"]["pending"] == 1
    assert pending["counts"]["verified"] == 3
    assert STATIONS[0] not in persisted

    waiting.clear()
    resumed = run()
    assert resumed["status"] == "complete"
    assert resumed["counts"]["verified"] == 1
    assert written == STATIONS[1:] + STATIONS[:1]
    assert run()["status"] == "complete"
    assert len(written) == 4


def test_incomplete_protected_unit_is_never_rewritten_or_reported_complete(late_backend, tmp_path):
    backend, _, written, persisted = late_backend
    code = STATIONS[0]
    options = dict(execute=True, audit_dir=tmp_path, backend=backend)
    recovery.run_late_weather_recovery(ISSUE, MODELS, [code], **options)
    persisted[code] = persisted[code].iloc[:-1].assign(flag=0)

    result = recovery.run_late_weather_recovery(ISSUE, MODELS, [code], **options)

    assert result["status"] == "error"
    assert "protected DAY unit" in result["errors"][0]["reason"]
    assert written == [code]
    assert len(persisted[code]) == 10


@pytest.mark.parametrize(
    "scope",
    [
        ["--issue-dates", ISSUE.isoformat(), "--stations", STATIONS[0]],
        [
            "--issue-dates",
            ISSUE.isoformat(),
            "--forecast-date",
            ISSUE.isoformat(),
            "--configured-stations",
        ],
        [
            "--issue-dates",
            "2020-03-11",
            "--forecast-date",
            ISSUE.isoformat(),
            "--stations",
            STATIONS[0],
        ],
        [
            "--issue-dates",
            ISSUE.isoformat(),
            "2020-03-11",
            "--forecast-date",
            ISSUE.isoformat(),
            "--stations",
            STATIONS[0],
        ],
        ["--latest", "--forecast-date", ISSUE.isoformat(), "--configured-stations"],
    ],
)
def test_late_weather_cli_requires_explicit_matching_issue_and_stations(monkeypatch, scope):
    backend = Mock()
    monkeypatch.setattr(recovery, "Backend", backend)
    monkeypatch.setattr(sys, "argv", ["recover", "--late-weather", "--models", "TFT", *scope])

    with pytest.raises(SystemExit) as error:
        recovery.main()

    assert error.value.code == 2
    backend.assert_not_called()


@pytest.mark.parametrize(("status", "expected"), [("pending", 3), ("error", 1), ("complete", 0)])
def test_late_weather_cli_propagates_exact_scope_and_status(
    monkeypatch, capsys, tmp_path, status, expected
):
    _configure_exact_cli(monkeypatch, tmp_path)
    _publish_weather(tmp_path)
    backend = Mock()

    def guarded_execute(*args, **kwargs):
        with pytest.raises(ForecastWriteBusy):
            with forecast_write_lease(required=True, wait=False):
                pytest.fail("Exact recovery already owns this lease")
        return {"status": status}

    run = Mock(side_effect=guarded_execute)
    monkeypatch.setattr(recovery, "Backend", lambda: backend)
    monkeypatch.setattr(recovery, "run_late_weather_recovery", run)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "recover",
            "--late-weather",
            "--issue-dates",
            ISSUE.isoformat(),
            "--forecast-date",
            ISSUE.isoformat(),
            "--stations",
            STATIONS[0],
            "--models",
            "TFT",
            "--execute",
        ],
    )

    assert recovery.main() == expected
    run.assert_called_once_with(
        ISSUE,
        ["TFT"],
        STATIONS[:1],
        execute=True,
        audit_dir=None,
        budget_seconds=300,
        backend=backend,
    )
    backend.module.sl.load_environment.assert_called_once()
    assert json.loads(capsys.readouterr().out)["status"] == status


def test_busy_owned_partial_reports_pending_without_trying_to_write(
    late_backend, tmp_path, monkeypatch
):
    backend, _, written, persisted = late_backend
    code = STATIONS[0]
    write = backend.module._write_ml_forecast_to_api

    def write_partial(frame, horizon, model):
        write(frame, horizon, model)
        persisted[code] = persisted[code].iloc[:2]
        return False

    monkeypatch.setattr(backend.module, "_write_ml_forecast_to_api", write_partial)

    def run():
        return recovery.run_late_weather_recovery(
            ISSUE, MODELS, [code], execute=True, audit_dir=tmp_path, backend=backend
        )

    failed = run()
    assert failed["status"] == "error"
    assert failed["results"][0]["write_started"] is True
    lock = tmp_path / "late_weather" / (recovery.unit_id(failed["results"][0]) + ".lock")

    with recovery.unit_lock(lock) as acquired:
        assert acquired
        busy = run()

    assert busy["status"] == "pending"
    assert busy["results"][0]["status"] == "locked"
    assert not busy["errors"]
    assert written == [code]
    assert len(persisted[code]) == 2


@pytest.mark.parametrize("exact_started", [True, False])
@pytest.mark.parametrize("explicit_directory", [True, False])
def test_only_the_lane_that_started_a_partial_write_can_resume_it(
    late_backend, tmp_path, monkeypatch, exact_started, explicit_directory
):
    backend, _, _, persisted = late_backend
    code = STATIONS[0]
    compute = backend.module.compute_recovery_unit
    seed = compute({"issue_date": ISSUE.isoformat(), "code": code, "same_day_weather": True}, 1)
    fields = ["q05", "q25", "forecasted_discharge", "q75", "q95"]
    persisted[code] = _api_rows(seed, code).assign(
        flag=3, **{field: float("nan") for field in fields}
    )

    calls = []
    writes = []

    def compute_for_lane(candidate, timeout):
        calls.append(candidate.get("same_day_weather", False))
        return compute({**candidate, "same_day_weather": True}, timeout)

    def write_partial_then_resume(frame, horizon, model):
        assert (horizon, model) == ("day", "TFT")
        writes.append(frame.copy())
        accepted = _api_rows(frame.iloc[:2] if len(writes) == 1 else frame, code)
        intact = persisted[code].loc[~persisted[code]["target"].isin(accepted["target"])]
        persisted[code] = pd.concat([intact, accepted], ignore_index=True).sort_values("target")
        return len(writes) > 1

    monkeypatch.setattr(backend.module, "compute_recovery_unit", compute_for_lane)
    monkeypatch.setattr(backend.module, "_write_ml_forecast_to_api", write_partial_then_resume)
    monkeypatch.setenv("ML_FAILED_ISSUE_RECOVERY_AUDIT_DIR", str(tmp_path))
    options = dict(
        execute=True, audit_dir=tmp_path if explicit_directory else None, backend=backend
    )

    def run(exact):
        if exact:
            return recovery.run_late_weather_recovery(ISSUE, MODELS, [code], **options)
        return recovery.run_recovery([ISSUE.isoformat()], MODELS, [code], **options)

    interrupted = run(exact_started)
    assert interrupted["status"] == "error"
    state = interrupted["results"][0]
    assert state["write_started"] is True
    artifact_dir = tmp_path / "late_weather" if exact_started else tmp_path
    assert Path(state["computed_artifact"]).parent == artifact_dir
    partial = persisted[code].copy(deep=True)

    rejected = run(not exact_started)
    assert rejected["status"] == "error"
    assert rejected["results"] == []
    pd.testing.assert_frame_equal(partial, persisted[code])
    assert len(writes) == 1

    resumed = run(exact_started)
    assert resumed["status"] == "complete"
    assert resumed["counts"]["verified"] == 1
    assert calls == [exact_started]
    assert len(writes) == 2
    assert writes[1]["date"].tolist() == TARGETS[2:].tolist()
    pd.testing.assert_frame_equal(
        partial.loc[partial["flag"].eq(4)].reset_index(drop=True),
        persisted[code].iloc[:2].reset_index(drop=True),
    )
    assert persisted[code]["flag"].eq(4).all()


def test_exact_recovery_requires_api_even_when_csv_forcing_is_available(
    late_backend, tmp_path, monkeypatch
):
    backend, _, written, _ = late_backend
    monkeypatch.setenv("SAPPHIRE_API_ENABLED", "false")

    result = recovery.run_late_weather_recovery(
        ISSUE, MODELS, STATIONS, execute=True, audit_dir=tmp_path, backend=backend
    )

    assert result["status"] == "blocked"
    assert "SAPPHIRE_API_ENABLED=false" in result["reason"]
    assert not written
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("injected_issue", [None, "2020-03-11", "20200312"])
def test_late_weather_execute_requires_injected_weather_issue(monkeypatch, capsys, injected_issue):
    if injected_issue is None:
        monkeypatch.delenv("SAPPHIRE_RECAP_WEATHER_ISSUE_DATE", raising=False)
    else:
        monkeypatch.setenv("SAPPHIRE_RECAP_WEATHER_ISSUE_DATE", injected_issue)
    backend = Mock()
    monkeypatch.setattr(recovery, "Backend", backend)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "recover",
            "--late-weather",
            "--execute",
            "--issue-dates",
            ISSUE.isoformat(),
            "--forecast-date",
            ISSUE.isoformat(),
            "--models",
            "TFT",
            "--stations",
            STATIONS[0],
        ],
    )

    with pytest.raises(SystemExit) as error:
        recovery.main()

    assert error.value.code == 2
    assert "requires SAPPHIRE_RECAP_WEATHER_ISSUE_DATE" in capsys.readouterr().err
    backend.assert_not_called()


@pytest.mark.parametrize(
    ("lane_options", "selected", "execute"),
    [
        (["--late-weather"], "run_late_weather_recovery", False),
        (["--execute"], "run_recovery", True),
    ],
)
def test_weather_issue_gate_does_not_block_preview_or_historical(
    monkeypatch, lane_options, selected, execute
):
    monkeypatch.delenv("SAPPHIRE_RECAP_WEATHER_ISSUE_DATE", raising=False)
    monkeypatch.setattr(recovery, "Backend", Mock())
    run = Mock(return_value={"status": "complete"})
    monkeypatch.setattr(recovery, selected, run)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "recover",
            "--issue-dates",
            ISSUE.isoformat(),
            "--forecast-date",
            ISSUE.isoformat(),
            "--models",
            "TFT",
            "--stations",
            STATIONS[0],
            *lane_options,
        ],
    )
    assert recovery.main() == 0
    assert run.call_args.kwargs["execute"] is execute


def test_forecast_writer_contention_defers_before_opening_the_weather_lease(
    monkeypatch, capsys, tmp_path
):
    _configure_exact_cli(monkeypatch, tmp_path)
    monkeypatch.setattr(recovery, "Backend", Mock())
    run = Mock()
    monkeypatch.setattr(recovery, "run_late_weather_recovery", run)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "recover",
            "--late-weather",
            "--execute",
            "--issue-dates",
            ISSUE.isoformat(),
            "--forecast-date",
            ISSUE.isoformat(),
            "--models",
            "TFT",
            "--stations",
            STATIONS[0],
        ],
    )

    with forecast_write_lease(required=True):
        assert recovery.main() == recovery.LATE_WEATHER_PENDING_EXIT

    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "pending"
    assert "forecast writer holds the deployment lease" in result["reason"]
    assert not (tmp_path / "recap_weather").exists()
    run.assert_not_called()


@pytest.mark.parametrize(
    ("options", "selected"),
    [
        (["--latest", "--configured-stations"], "run_maintenance_recovery"),
        (["--issue-dates", ISSUE.isoformat(), "--stations", STATIONS[0]], "run_recovery"),
    ],
)
def test_coordinated_manual_and_maintenance_recovery_hold_write_lease(
    monkeypatch, tmp_path, options, selected
):
    monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", "recap")
    monkeypatch.setenv("SAPPHIRE_RECAP_COORDINATED_WEATHER", "true")
    monkeypatch.setenv("ieasyforecast_intermediate_data_path", str(tmp_path))
    monkeypatch.setattr(recovery, "Backend", Mock())

    def assert_held(*args, **kwargs):
        with pytest.raises(ForecastWriteBusy):
            with forecast_write_lease(required=True, wait=False):
                pytest.fail("Ordinary recovery must use the exact lane's lease")
        return {"status": "complete"}

    monkeypatch.setattr(recovery, selected, assert_held)
    monkeypatch.setattr(
        sys,
        "argv",
        ["recover", "--execute", "--forecast-date", ISSUE.isoformat(), "--models", "TFT", *options],
    )

    assert recovery.main() == 0


@pytest.mark.parametrize("flag", [1, 2])
def test_day_failure_flags_remain_protected_without_exact_success(late_backend, tmp_path, flag):
    backend, _, written, persisted = late_backend
    code = STATIONS[0]
    options = dict(execute=True, audit_dir=tmp_path, backend=backend)
    recovery.run_late_weather_recovery(ISSUE, MODELS, [code], **options)
    persisted[code] = persisted[code].assign(flag=flag)

    result = recovery.run_late_weather_recovery(ISSUE, MODELS, [code], **options)

    assert result["status"] == "error"
    assert "operational failure flags" in result["errors"][0]["reason"]
    assert len(written) == 1
    assert backend.preview([ISSUE.isoformat()], MODELS, [code])["skipped"]


@pytest.mark.parametrize("other_generation", ["absent", "wrong-issue", "wrong-backend"])
def test_exact_cli_checks_weather_generation_before_running_any_recovery(
    monkeypatch, capsys, tmp_path, other_generation
):
    _configure_exact_cli(monkeypatch, tmp_path)
    if other_generation == "wrong-issue":
        _publish_weather(tmp_path, ISSUE - timedelta(days=1))
    elif other_generation == "wrong-backend":
        _publish_weather(tmp_path, url="http://other.test.invalid:8000")
    backend = Mock()
    run = Mock()
    monkeypatch.setattr(recovery, "Backend", lambda: backend)
    monkeypatch.setattr(recovery, "run_late_weather_recovery", run)
    monkeypatch.setattr(sys, "argv", _exact_cli_arguments())

    assert recovery.main() == recovery.LATE_WEATHER_PENDING_EXIT
    assert json.loads(capsys.readouterr().out)["status"] == "pending"
    run.assert_not_called()


def _exact_cli_arguments():
    return [
        "recover",
        "--late-weather",
        "--execute",
        "--issue-dates",
        ISSUE.isoformat(),
        "--forecast-date",
        ISSUE.isoformat(),
        "--models",
        MODELS[0],
        "--stations",
        STATIONS[0],
    ]


def test_cli_resumes_an_owned_partial_only_while_matching_weather_is_leased(
    late_backend, monkeypatch, capsys, tmp_path
):
    import fcntl

    _configure_exact_cli(monkeypatch, tmp_path)
    backend, _, written, persisted = late_backend
    code = STATIONS[0]
    original_write = backend.module._write_ml_forecast_to_api

    def write_partial(frame, horizon, model):
        original_write(frame, horizon, model)
        persisted[code] = persisted[code].iloc[:2].copy()
        return False

    monkeypatch.setattr(backend.module, "_write_ml_forecast_to_api", write_partial)
    failed = recovery.run_late_weather_recovery(
        ISSUE, MODELS, [code], execute=True, audit_dir=tmp_path, backend=backend
    )
    assert failed["status"] == "error"
    assert failed["results"][0]["write_started"] is True
    original_backend = recovery.Backend
    monkeypatch.setattr(
        recovery, "Backend", lambda module=None: original_backend(module or backend.module)
    )
    monkeypatch.setattr(sys, "argv", [*_exact_cli_arguments(), "--audit-dir", str(tmp_path)])
    monkeypatch.setattr(backend.module.sl, "load_environment", lambda: None)

    assert recovery.main() == recovery.LATE_WEATHER_PENDING_EXIT
    assert len(written) == 1 and len(persisted[code]) == 2
    capsys.readouterr()

    state = _publish_weather(tmp_path)

    def cannot_compute(*args, **kwargs):
        pytest.fail("An owned partial resumes its validated artifact")

    def write_remaining(frame, horizon, model):
        with state._lock_path.open("a") as stream, pytest.raises(BlockingIOError):
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(ForecastWriteBusy):
            with forecast_write_lease(required=True, wait=False):
                pytest.fail("The resume must hold the forecast-write lease")
        assert len(frame) == 9
        previous = persisted.pop(code)
        written_ok = original_write(frame, horizon, model)
        persisted[code] = pd.concat([previous, persisted[code]], ignore_index=True)
        return written_ok

    monkeypatch.setattr(backend.module, "compute_recovery_unit", cannot_compute)
    monkeypatch.setattr(backend.module, "_write_ml_forecast_to_api", write_remaining)

    assert recovery.main() == 0
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "complete"
    assert result["counts"]["verified"] == 1
    assert len(written) == 2 and len(persisted[code]) == 11
