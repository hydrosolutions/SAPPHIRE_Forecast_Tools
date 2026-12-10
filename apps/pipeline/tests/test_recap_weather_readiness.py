"""Staged Recap Luigi contracts with local state and a mocked container boundary."""

import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock

import pipeline_docker as pipeline
import pytest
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
    assert not pipeline.get_gateway_dependency(recap_request=REQUEST).complete()
    assert not Path(pipeline.get_marker_filepath("preprocessing_gateway")).exists()
    assert child.call_args.kwargs["command"] == [
        "uv",
        "run",
        "publish_recap_weather.py",
        "--issue-date",
        "2026-12-10",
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
