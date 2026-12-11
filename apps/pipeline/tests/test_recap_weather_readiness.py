"""Staged Recap Luigi contracts with local state and a mocked container boundary."""

import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock

import pipeline_docker as pipeline
import pytest
from luigi.execution_summary import LuigiStatusCode
from recap_weather_state import (
    DEFAULT_WEATHER_API_URL,
    RecapWeatherState,
    WeatherGeneration,
    api_weather_backend,
)

ISSUE = date(2026, 12, 10)
FIRST = ISSUE - timedelta(days=1)
LAST = ISSUE + timedelta(days=10)
REQUEST = {"issue_date": ISSUE, "first_day": FIRST, "last_day": LAST}
BACKEND = api_weather_backend(DEFAULT_WEATHER_API_URL)


@pytest.fixture
def staged(tmp_path, monkeypatch):
    mounted = tmp_path / "mounted-intermediate"
    marker_dir = mounted / "marker_files"
    marker_dir.mkdir(parents=True)
    monkeypatch.setattr(pipeline, "MARKER_DIR", str(marker_dir))
    monkeypatch.setenv("ieasyforecast_intermediate_data_path", f"../../..{mounted}")
    monkeypatch.setenv("ieasyhydroforecast_data_root_dir", str(tmp_path / "wrapper-host"))
    monkeypatch.setenv("ieasyhydroforecast_organization", "kghm")
    monkeypatch.delenv("SAPPHIRE_DG_PROVIDER", raising=False)
    monkeypatch.setenv("SAPPHIRE_API_ENABLED", "true")
    monkeypatch.setenv("SAPPHIRE_API_URL", DEFAULT_WEATHER_API_URL)
    return mounted, RecapWeatherState(mounted)


def _publish(state, *, issue=ISSUE, first=FIRST, last=LAST, pending=False, backend=BACKEND):
    cycle = datetime.combine(issue, datetime.min.time(), tzinfo=UTC)
    generation = WeatherGeneration(
        issue, cycle, first, last, frozenset({"weather"}), f"{backend}.gen-1"
    )
    with state.writer() as writer:
        writer.begin(generation)
        if not pending:
            writer.publish(generation)


def _attempt(monkeypatch, attempt_id, status, **request):
    child = Mock(return_value=("container", status, "synthetic-sensitive-child-text"))
    monkeypatch.setattr(pipeline.RecapWeatherPublicationAttempt, "run_docker_container", child)
    notification = Mock(side_effect=AssertionError("No email delivery in staged Recap workflow"))
    monkeypatch.setattr(pipeline.DockerTaskBase, "send_failure_notification", notification)
    attempt = pipeline.RecapWeatherPublicationAttempt(attempt_id=attempt_id, **(REQUEST | request))
    return attempt, child


def _receipt(attempt):
    return json.loads(Path(attempt.output().path).read_text())


def test_explicit_ready_ignores_legacy_marker_and_checks_live_generation(staged):
    _, state = staged
    Path(pipeline.get_marker_filepath("preprocessing_gateway")).write_text("legacy done")
    explicit = pipeline.get_gateway_dependency(recap_request=REQUEST)
    assert isinstance(explicit, pipeline.ExternalRecapWeatherReady)
    assert not explicit.complete()

    _publish(state)
    assert explicit.complete()
    assert not pipeline.get_gateway_dependency(
        recap_request=REQUEST | {"streams": ("weather", "ensemble")}
    ).complete()
    assert not pipeline.get_gateway_dependency(
        recap_request=REQUEST | {"last_day": LAST + timedelta(days=1)}
    ).complete()
    assert not pipeline.get_gateway_dependency(
        recap_request=REQUEST | {"issue_date": ISSUE + timedelta(days=1)}
    ).complete()


def test_legacy_marker_and_command_use_original_tasks(staged, monkeypatch):
    monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", "legacy")
    with pytest.raises(ValueError, match="requires the Recap provider"):
        pipeline.get_gateway_dependency(recap_request=REQUEST)

    task = pipeline.get_gateway_dependency()
    assert isinstance(task, pipeline.PreprocessingGatewayQuantileMapping)
    child = Mock(return_value=("container", 0, ""))
    monkeypatch.setattr(pipeline.PreprocessingGatewayQuantileMapping, "run_docker_container", child)
    monkeypatch.setattr(
        pipeline.PreprocessingGatewayQuantileMapping,
        "execute_with_retries",
        lambda self, invoke: (invoke(1), ("Success", "done"))[1],
    )
    task.run()

    assert child.call_args.kwargs["image_name"] == "sapphire-prepgateway"
    assert "command" not in child.call_args.kwargs
    assert isinstance(pipeline.get_gateway_dependency(), pipeline.ExternalPreprocessingGateway)


def test_attempt_receipts_are_distinct_and_do_not_satisfy_readiness(staged, monkeypatch):
    mounted, state = staged
    morning, child = _attempt(monkeypatch, "morning-1", 75)
    assert not morning.complete()
    morning.run()

    assert morning.complete()  # The attempt finished, but the forcing is still pending.
    assert _receipt(morning)["status"] == "DEFERRED"
    assert _receipt(morning)["generation"] is None
    assert "origin" not in _receipt(morning)
    assert not pipeline.get_gateway_dependency(recap_request=REQUEST).complete()
    assert not Path(pipeline.get_marker_filepath("preprocessing_gateway")).exists()
    assert child.call_args.kwargs["command"] == [
        "uv",
        "run",
        "publish_recap_weather.py",
        "--issue-date",
        "2026-12-10",
        "--first-day",
        "2026-12-09",
        "--last-day",
        "2026-12-20",
        "--streams",
        "weather",
        "--backend-identity",
        BACKEND,
    ]
    assert str(mounted) in [volume["bind"] for volume in child.call_args.kwargs["volumes"].values()]

    late, _ = _attempt(monkeypatch, "late-2", 0)
    assert late.task_id != morning.task_id
    assert late.output().path != morning.output().path
    assert Path(late.output().path).is_relative_to(mounted)
    assert not late.complete()
    _publish(state)
    late.run()

    assert late.complete()
    assert _receipt(late)["status"] == "READY"
    assert _receipt(late)["generation"] == f"{BACKEND}.gen-1"
    assert _receipt(late)["backend_identity"] == BACKEND
    assert _receipt(morning)["status"] == "DEFERRED"
    assert pipeline.get_gateway_dependency(recap_request=REQUEST).complete()


@pytest.mark.parametrize(
    "state_case",
    ["absent", "pending", "wrong-issue", "short-window", "missing-stream", "wrong-backend"],
)
def test_attempt_exit_zero_requires_exact_active_readiness(staged, monkeypatch, state_case):
    _, state = staged
    Path(pipeline.get_marker_filepath("preprocessing_gateway")).write_text("legacy done")
    request = {}
    if state_case == "pending":
        _publish(state, pending=True)
    elif state_case == "wrong-issue":
        _publish(state, issue=FIRST)
    elif state_case == "short-window":
        _publish(state, last=LAST - timedelta(days=1))
    elif state_case == "missing-stream":
        _publish(state)
        request["streams"] = ("weather", "ensemble")
    elif state_case == "wrong-backend":
        _publish(state, backend=api_weather_backend("http://another-route.invalid"))

    task, _ = _attempt(monkeypatch, f"zero-{state_case}", 0, **request)
    with pytest.raises(RuntimeError, match="exited 0 without verified weather"):
        task.run()
    assert not task.complete()


def test_attempt_hard_failure_is_redacted_even_when_weather_is_ready(staged, monkeypatch, capsys):
    _, state = staged
    _publish(state)
    task, _ = _attempt(monkeypatch, "hard-1", 1)

    with pytest.raises(
        RuntimeError, match=r"Recap publication failed for 2026-12-10 \(exit 1\)"
    ) as exc:
        task.run()

    assert "synthetic-sensitive-child-text" not in str(exc.value) + capsys.readouterr().out
    assert not task.complete()
    assert pipeline.get_gateway_dependency(recap_request=REQUEST).complete()


def test_attempt_rejects_path_traversal_before_running_container(staged, monkeypatch):
    task, child = _attempt(monkeypatch, "../not-an-attempt", 75)

    with pytest.raises(ValueError, match="attempt ID"):
        task.run()

    child.assert_not_called()


def test_snow_failure_retains_deferred_weather_receipt(staged, monkeypatch):
    task, _ = _attempt(monkeypatch, "snow-failed", 76)

    with pytest.raises(RuntimeError, match="Snow processing failed for deferred Recap issue"):
        task.run()

    assert not task.complete()
    assert _receipt(task) == {
        **task._scope(),
        "status": "DEFERRED",
        "generation": None,
        "snow_failed": True,
    }


def test_deferred_attempt_cannot_complete_from_a_prior_ready_generation(staged, monkeypatch):
    _, state = staged
    _publish(state)
    morning, _ = _attempt(monkeypatch, "morning-deferred", 75)
    morning.run()

    assert pipeline.get_gateway_dependency(recap_request=REQUEST).complete()
    assert not morning.clone(pipeline.ExternalRecapWeatherReady).complete()


@pytest.fixture
def operational(staged, monkeypatch):
    pipeline.luigi.task_register.Register.clear_instance_cache()
    mounted, state = staged
    monkeypatch.setenv("SAPPHIRE_RECAP_SCHEDULED_WEATHER", "true")
    monkeypatch.setenv("SAPPHIRE_RECAP_COORDINATED_WEATHER", "true")
    monkeypatch.setenv("SAPPHIRE_RECAP_WEATHER_INVENTORY", "weather-inventory.json")
    monkeypatch.setenv("ieasyhydroforecast_available_ML_models", "TFT,TIDE")
    monkeypatch.setattr(pipeline, "bishkek_issue_date", lambda: ISSUE)
    for task_type, target in (
        (pipeline.RunPreprocessingGatewayWorkflow, "gateway.log"),
        (pipeline.PreprocessingRunoff, "runoff.log"),
        (pipeline.LinearRegression, "lr.log"),
        (pipeline.RunMLModel, "ml.log"),
        (pipeline.RunLongTermForecast, "lt.log"),
    ):
        monkeypatch.setattr(
            task_type,
            "output",
            lambda self, target=target: pipeline.luigi.LocalTarget(str(mounted / target)),
        )
    monkeypatch.setattr(
        pipeline.RunPreprocessingGatewayWorkflow,
        "docker_logs_file_path",
        str(mounted / "gateway_workflow.log"),
    )
    yield mounted, state
    pipeline.luigi.task_register.Register.clear_instance_cache()


@pytest.mark.parametrize("child_exit", [0, 75])
def test_scheduled_gateway_ignores_stale_markers_and_keeps_independent_tasks(
    operational, monkeypatch, child_exit
):
    mounted, state = operational
    stale_marker = Path(pipeline.get_marker_filepath("preprocessing_gateway", ISSUE))
    stale_marker.write_text("stale legacy gateway marker")
    (mounted / "gateway.log").write_text("stale workflow output")
    backend = api_weather_backend("http://api-gateway:8000")

    def invoke(**kwargs):
        assert kwargs["network"] == "sapphire_sapphire-network"
        assert "SAPPHIRE_API_URL=http://api-gateway:8000" in kwargs["environment"]
        assert kwargs["command"][-2:] == ["--backend-identity", backend]
        if child_exit == 0:
            _publish(state, backend=backend)
        return "gateway", child_exit, ""

    gateway_child = Mock(side_effect=invoke)
    monkeypatch.setattr(
        pipeline.RecapWeatherPublicationAttempt, "run_docker_container", gateway_child
    )
    morning = pipeline.RunPreprocessingGatewayWorkflow()
    assert not morning.complete()
    result = pipeline.luigi.build([morning], local_scheduler=True, detailed_summary=True)
    gateway_child.assert_called_once()
    attempt = morning.requires()
    assert attempt.issue_date == ISSUE
    assert attempt.first_day == FIRST
    assert attempt.last_day == LAST
    assert attempt.attempt_id.startswith("morning-")
    assert result.status == (
        LuigiStatusCode.SUCCESS if child_exit == 0 else LuigiStatusCode.NOT_RUN
    )
    assert _receipt(attempt)["status"] == ("READY" if child_exit == 0 else "DEFERRED")
    assert _receipt(attempt)["origin"] == "scheduled_morning"
    assert morning.complete() is (child_exit == 0)
    assert (mounted / "gateway_workflow.log").exists() is (child_exit == 0)
    assert stale_marker.read_text() == "stale legacy gateway marker"

    def run_child(self):
        with self.output().open("w") as stream:
            stream.write("ran")

    for task_type in (
        pipeline.PreprocessingRunoff,
        pipeline.LinearRegression,
        pipeline.RunMLModel,
        pipeline.RunLongTermForecast,
    ):
        monkeypatch.setattr(task_type, "run", run_child)
    ml = pipeline.RunMLModel(model_type="TFT", prediction_mode="DECAD")
    lt = pipeline.RunLongTermForecast(forecast_mode="month_0")
    lr = pipeline.LinearRegression(prediction_mode="DECAD")
    forecasts = pipeline.luigi.build([ml, lt, lr], local_scheduler=True, detailed_summary=True)
    assert forecasts.status == (
        LuigiStatusCode.SUCCESS if child_exit == 0 else LuigiStatusCode.MISSING_EXT
    )
    assert (mounted / "runoff.log").read_text() == "ran"
    assert (mounted / "lr.log").read_text() == "ran"
    assert ml.output().exists() is (child_exit == 0)
    assert lt.output().exists() is (child_exit == 0)


def test_scheduled_snow_failure_keeps_weather_deferral_discoverable(operational, monkeypatch):
    from apps.pipeline.src.recap_deferred_issue import DeferredIssueStore

    mounted, _ = operational
    attempt = pipeline.RunPreprocessingGatewayWorkflow().requires()
    monkeypatch.setattr(
        pipeline.RecapWeatherPublicationAttempt,
        "run_docker_container",
        Mock(return_value=("gateway", 76, "")),
    )
    with pytest.raises(RuntimeError, match="Snow processing failed"):
        attempt.run()
    assert not attempt.complete()
    assert _receipt(attempt)["snow_failed"] is True
    assert _receipt(attempt)["origin"] == "scheduled_morning"
    assert DeferredIssueStore(mounted).find_scheduled_deferral(
        ISSUE,
        backend_identity=attempt.backend_identity,
        first_day=FIRST,
        last_day=LAST,
        streams=frozenset({"weather"}),
    ) == Path(attempt.output().path)


def test_scheduled_ml_and_lt_pass_the_verified_route_and_issue_to_children(
    operational, monkeypatch
):
    _, state = operational
    backend = api_weather_backend("http://api-gateway:8000")
    _publish(state, backend=backend)

    monkeypatch.setattr(
        pipeline.DockerTaskBase,
        "execute_with_retries",
        lambda self, invoke: (invoke(1), ("Success", "done"))[1],
    )
    child = Mock(return_value=("container", 0, ""))
    monkeypatch.setattr(pipeline.DockerTaskBase, "run_docker_container", child)

    ml = pipeline.RunMLModel(model_type="TFT", prediction_mode="DECAD")
    lt = pipeline.RunLongTermForecast(forecast_mode="month_0")
    for task in (ml, lt):
        _, weather = task.requires()
        assert weather.issue_date == ISSUE and weather.backend_identity == backend
        assert weather.complete()
        task.run()
        options = child.call_args.kwargs
        assert options["network"] == "sapphire_sapphire-network"
        assert "SAPPHIRE_API_URL=http://api-gateway:8000" in options["environment"]
        assert f"SAPPHIRE_RECAP_WEATHER_ISSUE_DATE={ISSUE}" in options["environment"]
    assert f"SAPPHIRE_RECAP_WEATHER_LAST_DAY={LAST}" in child.call_args.kwargs["environment"]

    dated = pipeline.RunLongTermForecast(forecast_mode="month_0", issue_date=FIRST.isoformat())
    assert dated.requires() == []
    dated.run()
    options = child.call_args.kwargs
    assert options["command"][-3:] == ["--today", FIRST.isoformat(), "--recover"]
    assert not any(key.startswith("SAPPHIRE_RECAP_WEATHER_") for key in options["environment"])


@pytest.mark.parametrize(
    ("setting", "value"),
    [
        ("SAPPHIRE_RECAP_SCHEDULED_WEATHER", "false"),
        ("SAPPHIRE_RECAP_COORDINATED_WEATHER", "false"),
        ("SAPPHIRE_RECAP_WEATHER_INVENTORY", ""),
        ("ieasyhydroforecast_organization", "tjhm"),
        ("SAPPHIRE_DG_PROVIDER", "legacy"),
        ("SAPPHIRE_API_ENABLED", "false"),
        ("SAPPHIRE_SYNC_MODE", "maintenance"),
        ("ieasyhydroforecast_run_CM_models", "True"),
        ("ieasyhydroforecast_ensemble_forcing_required", "true"),
        ("SAPPHIRE_API_URL", "https://other.example.test"),
    ],
)
def test_operational_weather_gate_is_limited_to_control_only_recap(
    operational, monkeypatch, setting, value
):
    monkeypatch.setenv(setting, value)
    assert isinstance(
        pipeline.RunPreprocessingGatewayWorkflow().requires(),
        pipeline.PreprocessingGatewayQuantileMapping,
    )


def test_explicit_stage_keeps_its_configured_host_route_when_scheduled_weather_is_enabled(
    operational, monkeypatch
):
    _, state = operational
    _publish(state)
    attempt, child = _attempt(monkeypatch, "manual-stage", 0)

    attempt.run()

    assert _receipt(attempt)["backend_identity"] == BACKEND
    assert child.call_args.kwargs["command"][-2:] == ["--backend-identity", BACKEND]
    assert "network" not in child.call_args.kwargs
    assert not any(
        value.startswith("SAPPHIRE_API_URL=") for value in child.call_args.kwargs["environment"]
    )
