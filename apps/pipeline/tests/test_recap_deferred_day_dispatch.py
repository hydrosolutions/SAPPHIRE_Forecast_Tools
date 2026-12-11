"""Run the registered DAY replay adapter with synthetic Docker outcomes."""

import json
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import pipeline_docker as pipeline
import pytest
from recap_weather_state import RecapWeatherState, WeatherGeneration, api_weather_backend

from apps.pipeline.src.recap_deferred_issue import (
    SCHEDULED_MORNING_ORIGIN,
    DeferredIssuePlan,
    DeferredIssueStore,
    RecoveryScope,
)

ISSUE = date(2026, 12, 10)
ZONE = ZoneInfo("Asia/Bishkek")
EVENING = datetime(2026, 12, 10, 19, tzinfo=ZONE)
FIRST = ISSUE - timedelta(days=1)
LAST = ISSUE + timedelta(days=10)
DESTINATION = "synthetic-deployment"
BACKEND = api_weather_backend(pipeline._RECAP_API_URL)
TFT_A = RecoveryScope("day", "TFT", "90001")
TIDE = RecoveryScope("day", "TIDE", "90002")
TFT_B = RecoveryScope("day", "TFT", "90003")


@pytest.fixture
def replay(tmp_path, monkeypatch):
    monkeypatch.setattr(pipeline, "_recap_intermediate_path", lambda: str(tmp_path))
    monkeypatch.setattr(pipeline._RecapReplayDeadline, "confirm_replay_stopped", lambda *_: None)
    for key, value in {
        "SAPPHIRE_RECAP_SCHEDULED_WEATHER": "true",
        "SAPPHIRE_RECAP_COORDINATED_WEATHER": "true",
        "SAPPHIRE_RECAP_WEATHER_INVENTORY": "synthetic.json",
        "ieasyhydroforecast_organization": "kghm",
        "SAPPHIRE_DG_PROVIDER": "recap",
        "SAPPHIRE_SYNC_MODE": "operational",
        "SAPPHIRE_API_ENABLED": "true",
        "SAPPHIRE_API_URL": pipeline._RECAP_API_URL,
        "ieasyhydroforecast_run_CM_models": "false",
        "ieasyhydroforecast_ensemble_forcing_required": "false",
    }.items():
        monkeypatch.setenv(key, value)
    store = DeferredIssueStore(tmp_path)

    def register(**changes):
        plan = replace(
            DeferredIssuePlan(
                ISSUE,
                DESTINATION,
                BACKEND,
                str(ZONE),
                "morning-synthetic",
                FIRST,
                LAST,
                frozenset({"weather"}),
                EVENING - timedelta(hours=1),
                EVENING + timedelta(hours=4),
                2,
                (TFT_A, TIDE, TFT_B),
            ),
            **changes,
        )
        receipt = (
            tmp_path
            / "recap_weather"
            / "attempts"
            / ISSUE.isoformat()
            / f"{plan.morning_attempt}.json"
        )
        receipt.parent.mkdir(parents=True)
        receipt.write_text(
            json.dumps(
                {
                    "origin": SCHEDULED_MORNING_ORIGIN,
                    "status": "DEFERRED",
                    "generation": None,
                    "attempt_id": plan.morning_attempt,
                    "backend_identity": plan.backend_identity,
                    "issue_date": ISSUE.isoformat(),
                    "first_day": plan.first_day.isoformat(),
                    "last_day": plan.last_day.isoformat(),
                    "streams": sorted(plan.streams),
                }
            )
        )
        store.register_scheduled(plan, receipt)
        return plan

    def publish():
        generation = WeatherGeneration(
            ISSUE,
            datetime.combine(ISSUE, datetime.min.time(), UTC),
            FIRST,
            LAST,
            frozenset({"weather"}),
            f"{BACKEND}.synthetic-ready",
        )
        with RecapWeatherState(tmp_path).writer() as writer:
            writer.begin(generation)
            writer.publish(generation)

    def dispatch(**options):
        return pipeline.dispatch_deferred_recap_day(
            ISSUE,
            DESTINATION,
            **({"budget_seconds": 180, "max_units": 100, "now": lambda: EVENING} | options),
        )

    return register, publish, dispatch, store


def _entry(unit, **changes):
    return {"issue_date": ISSUE.isoformat(), "model": unit.model, "code": unit.station, **changes}


def _verified(unit):
    return _entry(
        unit,
        status="verified",
        n_targets=11,
        after={
            "rows": 11,
            "flag": 4,
            "values_verified": True,
        },
    )


def _document(*, status="complete", results=(), skipped=(), candidates=(), **changes):
    return {
        "issue_date": ISSUE.isoformat(),
        "status": status,
        "results": list(results),
        "errors": [],
        "preview": {
            "gate_blocked": None,
            "candidates": list(candidates),
            "blocked": [],
            "skipped": list(skipped),
        },
        **changes,
    }


def _logs(document):
    return f"A log message before receipt\n{json.dumps(document)}\nA diagnostic after receipt\n"


def test_replay_refreshes_exact_bridge_and_batches_same_model_once(replay, monkeypatch):
    register, publish, dispatch, store = replay
    register()
    child_calls = []

    def run_container(task, **kwargs):
        child_calls.append(kwargs)
        assert kwargs["network"] == pipeline._RECAP_API_NETWORK
        assert f"SAPPHIRE_API_URL={pipeline._RECAP_API_URL}" in kwargs["environment"]
        command = kwargs["command"]
        assert command[:2] == ["sh", "-c"]
        assert int(command[4]) <= int((EVENING + timedelta(seconds=180)).timestamp())
        assert 0 < task.timeout_seconds <= 180
        if kwargs["image_name"] == "sapphire-prepgateway":
            assert command[5:] == [
                "uv",
                "run",
                "publish_recap_weather.py",
                "--issue-date",
                ISSUE.isoformat(),
                "--first-day",
                FIRST.isoformat(),
                "--last-day",
                LAST.isoformat(),
                "--streams",
                "weather",
                "--backend-identity",
                BACKEND,
            ]
            publish()
            return "fixture", 0, ""
        assert f"SAPPHIRE_RECAP_WEATHER_ISSUE_DATE={ISSUE}" in kwargs["environment"]
        assert command[5:13] == [
            "uv",
            "run",
            "recover_failed_forecasts.py",
            "--late-weather",
            "--issue-dates",
            ISSUE.isoformat(),
            "--forecast-date",
            ISSUE.isoformat(),
        ]
        if command[14] == "TFT":
            assert command[15:] == ["--stations", "90001", "90003", "--execute"]
            document = _document(
                results=[_verified(TFT_A)],
                skipped=[_entry(TFT_B, reason="no flag-3 rows; unit carries flags [0, 4]")],
                candidates=[_entry(TFT_A)],
            )
        else:
            assert command[14:] == ["TIDE", "--stations", "90002", "--execute"]
            document = _document(results=[_verified(TIDE)], candidates=[_entry(TIDE)])
        return "fixture", 0, _logs(document)

    monkeypatch.setattr(pipeline.DockerTaskBase, "run_docker_container", run_container)

    result = dispatch()

    assert result.status == "complete" and not result.outstanding
    assert store.inspect(ISSUE)[1] == result
    assert [call["image_name"] for call in child_calls] == [
        "sapphire-prepgateway",
        "sapphire-ml",
        "sapphire-ml",
    ]
    assert dispatch() == result
    assert len(child_calls) == 3


def test_replay_batches_only_its_admitted_units_and_preserves_pending(replay, monkeypatch):
    register, publish, dispatch, _ = replay
    register(units=(TFT_A, TFT_B, TIDE))
    publish()
    result = _document(
        status="pending",
        candidates=[_entry(TFT_A)],
        results=[
            _entry(
                TFT_A,
                status="pending",
                reason="Required weather or observed discharge is incomplete",
            ),
        ],
    )
    child = Mock(return_value=("fixture", 3, _logs(result)))
    monkeypatch.setattr(pipeline.DockerTaskBase, "run_docker_container", child)

    progress = dispatch(max_units=1)

    assert progress.status == "pending"
    assert progress.outstanding == ((TFT_B, "scheduled"), (TIDE, "scheduled"), (TFT_A, "sources"))
    assert child.call_args.kwargs["command"][15:] == ["--stations", "90001", "--execute"]
    child.assert_called_once()


def test_replay_saves_verified_station_after_earlier_station_failed(replay, monkeypatch):
    register, publish, dispatch, store = replay
    register()
    publish()
    document = _document(
        status="error",
        candidates=[_entry(TFT_A), _entry(TFT_B)],
        results=[_entry(TFT_A, status="error"), _verified(TFT_B)],
        errors=[_entry(TFT_A, error="synthetic inference failure")],
    )
    child = Mock(return_value=("fixture", 1, _logs(document)))
    monkeypatch.setattr(pipeline.DockerTaskBase, "run_docker_container", child)

    result = dispatch()

    assert (result.status, result.reason) == ("error", "recovery_failed")
    assert result.outstanding == ((TIDE, "scheduled"), (TFT_A, "error"))
    assert store.inspect_scheduled(ISSUE)[1] == result
    child.assert_called_once()


@pytest.mark.parametrize(
    ("exit_status", "status", "reason"),
    [
        (75, "pending", "weather"),
        (124, "pending", "budget"),
        (0, "error", "refresh_failed"),
        (76, "pending", "weather_deferred_snow_failed"),
        (1, "error", "refresh_failed"),
    ],
)
def test_unverified_weather_stops_before_ml(replay, monkeypatch, exit_status, status, reason):
    register, _, dispatch, _ = replay
    register(units=(TFT_A,))
    child = Mock(return_value=("fixture", exit_status, ""))
    monkeypatch.setattr(pipeline.DockerTaskBase, "run_docker_container", child)

    progress = dispatch()

    assert (progress.status, progress.reason) == (status, reason)
    assert progress.outstanding == ((TFT_A, "scheduled"),)
    child.assert_called_once()
    assert child.call_args.kwargs["image_name"] == "sapphire-prepgateway"


@pytest.mark.parametrize(
    ("exit_status", "document", "outcome"),
    [
        (0, _document(status="disabled"), "error"),
        (0, _document(status="empty"), "error"),
        (0, _document(), "error"),
        (0, _document(results=[_verified(TFT_A)], issue_date="2026-12-09"), "error"),
        (0, _document(results=[_verified(TFT_B)]), "error"),
        (0, _document(results=[_entry(TFT_A, status="verified", n_targets=11)]), "error"),
        (0, _document(results=[_entry(TFT_A, status="protected")]), "sources"),
        (3, _document(status="pending", candidates=[_entry(TFT_A)], deferred=True), "budget"),
        (124, _document(results=[_verified(TFT_A)]), "budget"),
        (
            3,
            _document(
                status="pending",
                preview=None,
                reason="Another forecast writer holds the deployment lease",
            ),
            "budget",
        ),
        (
            3,
            _document(
                status="pending",
                preview=None,
                reason="Recap weather is not verified for the requested backend",
            ),
            "weather",
        ),
    ],
)
def test_replay_needs_exact_evidence_before_acknowledging(
    replay, monkeypatch, exit_status, document, outcome
):
    register, publish, dispatch, _ = replay
    register(units=(TFT_A,))
    publish()
    child = Mock(return_value=("fixture", exit_status, _logs(document)))
    monkeypatch.setattr(pipeline.DockerTaskBase, "run_docker_container", child)

    result = dispatch()

    if outcome == "error":
        assert result.status == "error" and result.outstanding == ((TFT_A, "error"),)
    else:
        assert result.status == "pending" and result.outstanding == ((TFT_A, outcome),)


def test_replay_never_launches_an_expired_or_unknown_issue(replay, monkeypatch):
    register, _, dispatch, _ = replay
    child = Mock(side_effect=AssertionError("No Docker call was eligible"))
    monkeypatch.setattr(pipeline.DockerTaskBase, "run_docker_container", child)
    assert dispatch() is None
    register(units=(TFT_A,))

    assert dispatch(now=lambda: EVENING + timedelta(hours=6)).status == "expired"
    child.assert_not_called()


def test_replay_refuses_incompatible_backend_before_docker(replay, monkeypatch):
    register, _, dispatch, _ = replay
    register(backend_identity=api_weather_backend("http://other.invalid:8000"))
    child = Mock(side_effect=AssertionError("A mismatched bridge must not start Docker"))
    monkeypatch.setattr(pipeline.DockerTaskBase, "run_docker_container", child)

    with pytest.raises(ValueError, match="scheduled Recap bridge"):
        dispatch()
    child.assert_not_called()


def test_replay_wait_budget_accounts_for_docker_startup_and_uses_existing_cleanup(monkeypatch):
    container = Mock(id="fixture")
    container.logs.return_value = b""
    docker_client = Mock()
    docker_client.containers.run.return_value = container
    docker_client.containers.list.return_value = []
    monkeypatch.setattr(pipeline.docker, "from_env", lambda: docker_client)
    monkeypatch.setattr(
        pipeline.pu, "there_is_a_newer_image_on_docker_hub", lambda *_a, **_k: False
    )
    child = pipeline._DeferredRecapDayBatch(attempt_id="fixture", timeout_seconds=5)
    child.set_replay_deadline(
        EVENING + timedelta(seconds=5), 5, lambda: EVENING, Mock(side_effect=[1, 8])
    )

    _, status, _ = child.run_batch(ISSUE, TFT_A.model, [TFT_A.station])

    assert status == 124
    container.wait.assert_not_called()
    container.stop.assert_called_once_with()
    container.remove.assert_called_once_with()


@pytest.mark.parametrize("inspection_available", [True, False])
def test_replay_cannot_confirm_cleanup_when_wait_and_stop_fail(
    monkeypatch, capsys, inspection_available
):
    from apps.pipeline.src.recap_deferred_issue import ReplayCleanupUnconfirmed

    container = Mock(id="fixture")
    container.name = "recap-day-replay-fixture_attempt_1_0"
    container.status = "running"
    container.wait.side_effect = OSError("synthetic wait failure")
    container.stop.side_effect = OSError("synthetic stop failure")
    docker_client = Mock()
    docker_client.containers.run.return_value = container
    if inspection_available:
        docker_client.containers.list.return_value = [container]
    else:
        docker_client.containers.list.side_effect = OSError("synthetic daemon failure")
    monkeypatch.setattr(pipeline.docker, "from_env", lambda: docker_client)
    monkeypatch.setattr(
        pipeline.pu, "there_is_a_newer_image_on_docker_hub", lambda *_a, **_k: False
    )
    child = pipeline._DeferredRecapDayBatch(attempt_id="fixture", timeout_seconds=60)
    child.set_replay_deadline(EVENING + timedelta(seconds=60), 60, lambda: EVENING, lambda: 0)

    with pytest.raises(ReplayCleanupUnconfirmed):
        child.run_batch(ISSUE, TFT_A.model, [TFT_A.station])

    container.wait.assert_called_once()
    container.stop.assert_called_once()
    container.remove.assert_not_called()
    docker_client.containers.list.assert_called_once_with(
        all=True, filters={"name": "recap-day-replay-fixture"}
    )
    assert "recap-day-replay-fixture_attempt_" in capsys.readouterr().out


def test_unconfirmed_replay_cleanup_remains_blocked_on_the_next_preflight(
    replay, monkeypatch, capsys
):
    from apps.pipeline.src.recap_deferred_issue import ReplayCleanupUnconfirmed

    register, publish, _, store = replay
    register(destination_scope=BACKEND, units=(TFT_A,))
    publish()
    monkeypatch.setattr(
        pipeline._DeferredRecapDayBatch, "run_batch", Mock(side_effect=ReplayCleanupUnconfirmed)
    )

    result = pipeline.dispatch_deferred_recap_day(
        ISSUE, BACKEND, budget_seconds=180, max_units=1, now=lambda: EVENING
    )

    assert result.status == "error" and result.reason == "cleanup_unconfirmed"
    assert store.inspect_scheduled(ISSUE)[1] == result
    assert pipeline.run_recap_daily_maintenance(["--preflight"]) == 78
    assert "cleanup is still unconfirmed" in capsys.readouterr().out


def test_daily_preflight_enumerates_only_canonical_registered_day_scope(
    replay, monkeypatch, capsys
):
    register, _, _, _ = replay
    register(destination_scope=BACKEND, units=(TFT_A,))
    monkeypatch.setattr(pipeline, "bishkek_issue_date", lambda: ISSUE)

    assert pipeline.run_recap_daily_maintenance(["--preflight"]) == 0

    assert capsys.readouterr().out.splitlines()[-1] == f"RECAP_DAILY_V1 {ISSUE} {ISSUE}"


def test_daily_preflight_rejects_unrelated_destination_scope(replay, capsys):
    register, _, _, _ = replay
    register(destination_scope="unrelated-vault", units=(TFT_A,))

    assert pipeline.run_recap_daily_maintenance(["--preflight"]) == 1

    assert "RECAP_DAILY_V1" not in capsys.readouterr().out


def test_daily_dispatch_acknowledges_hard_failure_after_child_exit(replay, monkeypatch):
    class EveningClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return EVENING.astimezone(tz)

    monkeypatch.setattr(pipeline.datetime, "datetime", EveningClock)
    register, publish, _, store = replay
    register(destination_scope=BACKEND, units=(TFT_A,))
    publish()
    container = Mock(id="fixture")
    container.wait.return_value = {"StatusCode": 1}
    container.logs.return_value = b"Recovery failed"
    docker_client = Mock()
    docker_client.containers.run.return_value = container
    monkeypatch.setattr(pipeline.docker, "from_env", lambda: docker_client)
    monkeypatch.setattr(
        pipeline.pu, "there_is_a_newer_image_on_docker_hub", lambda *_a, **_k: False
    )

    assert pipeline.run_recap_daily_maintenance(["--dispatch", ISSUE.isoformat()]) == 79

    container.wait.assert_called_once()
    container.remove.assert_called_once_with()
    result = store.inspect_scheduled(ISSUE)[1]
    assert (result.status, result.reason) == ("error", "recovery_failed")


def test_daily_dispatch_without_registered_plan_fails_without_acknowledgement(replay):
    assert pipeline.run_recap_daily_maintenance(["--dispatch", ISSUE.isoformat()]) == 1


def test_daily_dispatch_cannot_acknowledge_another_callers_replay(replay, monkeypatch, capsys):
    register, _, _, store = replay
    register(destination_scope=BACKEND, units=(TFT_A,))
    child = Mock(side_effect=AssertionError("Another dispatch already holds the replay lock"))
    monkeypatch.setattr(pipeline.DockerTaskBase, "run_docker_container", child)

    with store._lock() as acquired:
        assert acquired
        assert pipeline.run_recap_daily_maintenance(["--dispatch", ISSUE.isoformat()]) == 78

    child.assert_not_called()
    assert "pending (locked," in capsys.readouterr().out


def test_maintenance_worker_forwards_replay_reservation_without_changing_default(monkeypatch):
    name = "SAPPHIRE_RECAP_MAINTENANCE_EXCLUDED_ISSUES"
    monkeypatch.delenv(name, raising=False)
    baseline = pipeline._common_maintenance_env()
    monkeypatch.setenv(name, "2026-12-10,2026-12-05")

    assert pipeline._common_maintenance_env() == [*baseline, f"{name}=2026-12-05,2026-12-10"]
