"""Synthetic deferred weather, UTC rollover, and durable exact-scope dispatch."""

import json
import stat
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import pytest
from recap_weather_state import (
    RecapWeatherState,
    WeatherGeneration,
    WeatherNotReady,
    api_weather_backend,
)

from apps.pipeline.src.recap_deferred_issue import (
    SCHEDULED_MORNING_ORIGIN,
    DeferredIssuePlan,
    DeferredIssueStore,
    RecoveryResult,
    RecoveryScope,
    RefreshResult,
    ReplayCleanupUnconfirmed,
)

ISSUE = date(2026, 12, 10)
ZONE = "Asia/Bishkek"
ZONEINFO = ZoneInfo(ZONE)
BACKEND = api_weather_backend("http://api.example.test:8000")
EARLY = datetime(2026, 12, 10, 5, 55, tzinfo=ZONEINFO)
LATE = datetime(2026, 12, 10, 6, 15, tzinfo=ZONEINFO)
CUTOFF = datetime(2026, 12, 10, 21, tzinfo=ZONEINFO)
DAY = RecoveryScope("day", "example-day-model", "001")
PENTAD = RecoveryScope("pentad", "example-pentad-model", "001", sources=(DAY.model,))
DECAD = RecoveryScope("decad", "example-decad-model", "002", sources=("example-source",))
LT = RecoveryScope("long_term", "example-monthly-model", "003", mode="month_0")


@pytest.fixture
def plan():
    return DeferredIssuePlan(
        ISSUE,
        "destination-a",
        BACKEND,
        ZONE,
        "morning-attempt",
        ISSUE - timedelta(days=1),
        ISSUE + timedelta(days=10),
        frozenset({"weather"}),
        EARLY,
        CUTOFF,
        3,
        (DAY, PENTAD, DECAD, LT),
    )


def _receipt(base, plan, **fields):
    path = base / "recap_weather" / "attempts" / plan.issue_date.isoformat() / "attempt.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "status": "DEFERRED",
        "generation": None,
        "attempt_id": plan.morning_attempt,
        "backend_identity": plan.backend_identity,
        "issue_date": plan.issue_date.isoformat(),
        "first_day": plan.first_day.isoformat(),
        "last_day": plan.last_day.isoformat(),
        "streams": sorted(plan.streams),
    }
    path.write_text(json.dumps(payload | fields))
    return path


def _scheduled_receipt(base, plan, **fields):
    data = {"origin": SCHEDULED_MORNING_ORIGIN} | fields
    path = _receipt(base, plan, **data)
    return path.rename(path.with_name(f"{plan.morning_attempt}.json"))


def _find_scheduled_deferral(store, plan):
    return store.find_scheduled_deferral(
        plan.issue_date,
        backend_identity=plan.backend_identity,
        first_day=plan.first_day,
        last_day=plan.last_day,
        streams=plan.streams,
    )


def _ready(base, plan, **changes):
    generation = WeatherGeneration(
        plan.issue_date,
        datetime.combine(plan.issue_date - timedelta(days=1), datetime.min.time(), tzinfo=UTC),
        plan.first_day,
        plan.last_day,
        plan.streams,
        f"{plan.backend_identity}.test-generation",
    )
    generation = replace(generation, **changes)
    with RecapWeatherState(base).writer() as writer:
        writer.begin(generation)
        writer.publish(generation)


def _dispatch(store, refresh, recover, **options):
    issue = options.pop("issue_date", ISSUE)
    destination = options.pop("destination_scope", "destination-a")
    timezone = options.pop("timezone", ZONE)
    return store.dispatch(
        issue,
        destination,
        timezone,
        refresh=refresh,
        recover=recover,
        **(
            {"now": lambda: LATE, "monotonic": lambda: 0, "budget_seconds": 30, "max_units": 20}
            | options
        ),
    )


def _dispatch_scheduled(store, refresh, recover_batch, **options):
    return store.dispatch_scheduled(
        ISSUE,
        "destination-a",
        ZONE,
        refresh=refresh,
        recover_batch=recover_batch,
        **(
            {"now": lambda: LATE, "monotonic": lambda: 0, "budget_seconds": 30, "max_units": 20}
            | options
        ),
    )


def test_original_issue_recovers_after_utc_date_rollover(tmp_path, plan):
    assert EARLY.astimezone(UTC).date() != LATE.astimezone(UTC).date()
    store = DeferredIssueStore(tmp_path)
    store.register(plan, _receipt(tmp_path, plan))
    recover = Mock(return_value=RecoveryResult.VERIFIED)

    deferred = _dispatch(
        store, Mock(return_value=RefreshResult.PENDING), recover, now=lambda: EARLY
    )
    assert deferred.status == "pending" and deferred.reason == "weather"
    assert deferred.required_window == (plan.first_day, plan.last_day)
    assert deferred.admitted_cycle is None
    assert tuple(unit for unit, _ in deferred.outstanding) == plan.units
    recover.assert_not_called()

    def refresh(frozen, seconds):
        assert frozen == plan
        assert seconds > 0
        # The dispatcher does not retain a weather lease while refreshing it.
        _ready(tmp_path, plan)
        return RefreshResult.READY

    restarted = DeferredIssueStore(tmp_path)
    result = _dispatch(restarted, refresh, recover)
    assert result.status == "complete" and result.issue_date == ISSUE
    assert result.admitted_cycle == datetime(2026, 12, 9, tzinfo=UTC)
    assert [call.args[1] for call in recover.call_args_list] == [DAY, PENTAD, DECAD, LT]
    assert all(call.args[0].issue_date == ISSUE for call in recover.call_args_list)
    assert all(
        call.args[0].destination_scope == plan.destination_scope for call in recover.call_args_list
    )

    forbidden = Mock(side_effect=AssertionError("A completed plan must not dispatch"))
    assert _dispatch(restarted, forbidden, forbidden).status == "complete"
    forbidden.assert_not_called()
    file = tmp_path / "recap_weather" / "deferred" / f"{ISSUE}.json"
    assert stat.S_IMODE(file.stat().st_mode) == 0o600


@pytest.mark.parametrize(
    "fields",
    [
        {"origin": None},
        {"origin": "manual"},
        {"status": "READY", "generation": "ready-generation"},
        {"status": "ERROR"},
        {"generation": "unexpected"},
        {"issue_date": "2026-12-09"},
        {"first_day": "2026-12-08"},
        {"last_day": "2026-12-21"},
        {"streams": ["weather", "ensemble"]},
        {"streams": ["weather", "weather"]},
        {"backend_identity": api_weather_backend("http://wrong-backend.example.test")},
        {"attempt_id": "morning-unrelated"},
        {"snow_failed": "true"},
    ],
)
def test_scheduled_lookup_rejects_other_receipts(tmp_path, plan, fields):
    store = DeferredIssueStore(tmp_path)
    assert _find_scheduled_deferral(store, plan) is None
    assert not list(tmp_path.iterdir())
    (tmp_path / "preprocessing_gateway.marker").touch()
    receipt = _scheduled_receipt(tmp_path, plan, **fields)
    assert _find_scheduled_deferral(store, plan) is None
    with pytest.raises(ValueError, match="does not authorize"):
        store.register_scheduled(plan, receipt)
    assert not (tmp_path / "recap_weather" / "deferred").exists()


def test_scheduled_lookup_keeps_the_registered_receipt_with_competing_attempts(tmp_path, plan):
    store = DeferredIssueStore(tmp_path)
    competing_plan = replace(plan, morning_attempt="morning-0")
    registered_receipt = _scheduled_receipt(tmp_path, plan, snow_failed=True)
    competing_receipt = _scheduled_receipt(tmp_path, competing_plan)
    assert _find_scheduled_deferral(store, plan) == competing_receipt

    store.register_scheduled(plan, registered_receipt)
    restarted = DeferredIssueStore(tmp_path)
    restarted.register_scheduled(plan, registered_receipt)
    assert restarted.inspect_scheduled(ISSUE)[0] == plan
    assert _find_scheduled_deferral(restarted, plan) == registered_receipt
    with pytest.raises(ValueError, match="different frozen retry plan"):
        restarted.register_scheduled(competing_plan, competing_receipt)

    registered_receipt.unlink()
    assert _find_scheduled_deferral(restarted, plan) is None
    with pytest.raises(ValueError, match="does not authorize"):
        restarted.inspect_scheduled(ISSUE)
    assert competing_receipt.exists()


def test_scheduled_registration_rejects_a_mismatched_name_or_symlink(tmp_path, plan):
    store = DeferredIssueStore(tmp_path)
    receipt = _scheduled_receipt(tmp_path, plan)
    other = receipt.rename(receipt.with_name("morning-other.json"))
    with pytest.raises(ValueError, match="does not authorize"):
        store.register_scheduled(plan, other)
    receipt.symlink_to(other)
    assert _find_scheduled_deferral(store, plan) is None
    with pytest.raises(ValueError, match="does not authorize"):
        store.register_scheduled(plan, receipt)
    assert store.inspect(ISSUE) is None


def test_generic_staging_cannot_authorize_scheduled_dispatch(tmp_path, plan):
    store = DeferredIssueStore(tmp_path)
    receipt = _scheduled_receipt(tmp_path, plan)
    store.register(plan, receipt)
    assert store.inspect(ISSUE)[0] == plan
    validate = Mock()
    assert store.reserved_issue_dates(validate, scheduled=True) == ()
    with pytest.raises(ValueError, match="was not registered"):
        store.inspect_scheduled(ISSUE)
    with pytest.raises(ValueError, match="different frozen retry plan"):
        store.register_scheduled(plan, receipt)
    forbidden = Mock()
    with pytest.raises(ValueError, match="was not registered"):
        _dispatch_scheduled(store, forbidden, forbidden)
    validate.assert_not_called()
    forbidden.assert_not_called()


def test_batch_persists_verified_siblings_even_when_first_errored(tmp_path, plan):
    sibling = replace(DAY, station="002")
    plan = replace(plan, units=(DAY, PENTAD, sibling, LT))
    store = DeferredIssueStore(tmp_path)
    store.register_scheduled(plan, _scheduled_receipt(tmp_path, plan))
    _ready(tmp_path, plan)
    forbidden = Mock(side_effect=AssertionError("No weather refresh"))
    batch = Mock(return_value={DAY: RecoveryResult.ERROR, sibling: RecoveryResult.VERIFIED})

    result = _dispatch_scheduled(store, forbidden, batch, max_units=3)

    assert (result.status, result.reason) == ("error", "recovery_failed")
    assert result.outstanding == ((PENTAD, "scheduled"), (LT, "scheduled"), (DAY, "error"))
    batch.assert_called_once_with(plan, (DAY, PENTAD, sibling), 30)
    assert DeferredIssueStore(tmp_path).inspect_scheduled(ISSUE)[1] == result
    assert _dispatch_scheduled(store, forbidden, forbidden) == result
    forbidden.assert_not_called()


@pytest.mark.parametrize("interruption", ["deadline", "weather"])
def test_finished_batch_is_recorded_before_next_child_is_admitted(tmp_path, plan, interruption):
    sibling = replace(DAY, station="002")
    plan = replace(plan, units=(DAY, PENTAD, sibling))
    store = DeferredIssueStore(tmp_path)
    store.register_scheduled(plan, _scheduled_receipt(tmp_path, plan))
    _ready(tmp_path, plan)
    elapsed = 0

    def run_child(_plan, units, _seconds):
        nonlocal elapsed
        assert units == (DAY, PENTAD, sibling)
        if interruption == "deadline":
            elapsed = 31
        else:
            other_backend = api_weather_backend("http://other.example.test:8000")
            _ready(tmp_path, plan, generation=f"{other_backend}.test-generation")
        return {DAY: RecoveryResult.VERIFIED, sibling: RecoveryResult.VERIFIED}

    forbidden = Mock(side_effect=AssertionError("No weather refresh"))
    batch = Mock(side_effect=run_child)
    result = _dispatch_scheduled(store, forbidden, batch, monotonic=lambda: elapsed)

    assert result.status == "pending"
    assert result.reason == ("budget" if interruption == "deadline" else "weather")
    assert result.outstanding == ((PENTAD, "scheduled"),)
    assert (
        DeferredIssueStore(tmp_path).inspect_scheduled(ISSUE)[1].outstanding == result.outstanding
    )
    batch.assert_called_once()
    forbidden.assert_not_called()


@pytest.mark.parametrize("ready", [False, True])
def test_cleanup_unconfirmed_is_distinct_and_blocks_future_maintenance(tmp_path, plan, ready):
    store = DeferredIssueStore(tmp_path)
    store.register_scheduled(plan, _scheduled_receipt(tmp_path, plan))
    if ready:
        _ready(tmp_path, plan)
    unconfirmed = Mock(side_effect=ReplayCleanupUnconfirmed)
    forbidden = Mock(side_effect=AssertionError("No other child can be started"))
    refresh, batch = (forbidden, unconfirmed) if ready else (unconfirmed, forbidden)

    result = _dispatch_scheduled(store, refresh, batch)

    assert (result.status, result.reason) == ("error", "cleanup_unconfirmed")
    assert result.outstanding == tuple((unit, "scheduled") for unit in plan.units)
    restarted = DeferredIssueStore(tmp_path)
    with pytest.raises(ReplayCleanupUnconfirmed):
        restarted.reserved_issue_dates(forbidden, scheduled=True)
    assert _dispatch_scheduled(restarted, forbidden, forbidden) == result
    unconfirmed.assert_called_once()
    forbidden.assert_not_called()


def test_pending_work_rotates_and_verified_work_survives_restart(tmp_path, plan):
    store = DeferredIssueStore(tmp_path)
    receipt = _receipt(tmp_path, plan)
    store.register(plan, receipt)
    _ready(tmp_path, plan)
    refresh = Mock(side_effect=AssertionError("Weather already ready"))
    recover = Mock(side_effect=[RecoveryResult.RUNOFF, RecoveryResult.VERIFIED])
    result = _dispatch(store, refresh, recover, max_units=2)
    assert result.outstanding == ((DECAD, "scheduled"), (LT, "scheduled"), (DAY, "runoff"))
    assert [call.args[1] for call in recover.call_args_list] == [DAY, PENTAD]

    restarted = DeferredIssueStore(tmp_path)
    restarted.register(plan, receipt)
    next_batch = Mock(return_value=RecoveryResult.VERIFIED)
    result = _dispatch(restarted, refresh, next_batch)
    assert result.status == "complete"
    assert [call.args[1] for call in next_batch.call_args_list] == [DECAD, LT, DAY]
    refresh.assert_not_called()


@pytest.mark.parametrize(
    "fields",
    [
        {"status": "ERROR"},
        {"status": "READY", "generation": "some-generation"},
        {"generation": "unexpected"},
        {"first_day": "2026-12-01"},
        {"issue_date": "2026-12-09"},
        {"backend_identity": None},
        {"backend_identity": api_weather_backend("http://other-api.example.test:8000")},
        {"streams": ["weather", "weather"]},
    ],
)
def test_rejects_morning_receipts_that_do_not_authorize_exact_plan(tmp_path, plan, fields):
    store = DeferredIssueStore(tmp_path)
    with pytest.raises(ValueError, match="does not authorize"):
        store.register(plan, _receipt(tmp_path, plan, **fields))
    forbidden = Mock(side_effect=AssertionError("No plan exists"))
    with pytest.raises(FileNotFoundError):
        _dispatch(store, forbidden, forbidden)
    forbidden.assert_not_called()


@pytest.mark.parametrize(
    "changed",
    [
        {"destination_scope": "destination-b"},
        {"timezone": "UTC"},
        {"issue_date": ISSUE - timedelta(days=1)},
        {"now": lambda: EARLY - timedelta(days=1)},
    ],
)
def test_wrong_scope_issue_or_zone_date_never_dispatches(tmp_path, plan, changed):
    store = DeferredIssueStore(tmp_path)
    store.register(plan, _receipt(tmp_path, plan))
    forbidden = Mock(side_effect=AssertionError("Wrong scope"))
    with pytest.raises((ValueError, FileNotFoundError)):
        _dispatch(store, forbidden, forbidden, **changed)
    forbidden.assert_not_called()


def test_expired_window_and_refresh_attempt_limit_remain_explicit(tmp_path, plan):
    store = DeferredIssueStore(tmp_path)
    plan = replace(plan, max_refresh_attempts=1)
    store.register(plan, _receipt(tmp_path, plan))
    refresh = Mock(return_value=RefreshResult.PENDING)
    forbidden = Mock(side_effect=AssertionError("Weather unavailable"))
    assert _dispatch(store, refresh, forbidden).status == "pending"

    restarted = DeferredIssueStore(tmp_path)
    result = _dispatch(restarted, refresh, forbidden)
    assert result.status == "expired" and result.reason == "attempt_limit"
    assert refresh.call_count == 1
    forbidden.assert_not_called()


def test_local_cutoff_expires_even_while_utc_calendar_date_matches(tmp_path, plan):
    store = DeferredIssueStore(tmp_path)
    store.register(plan, _receipt(tmp_path, plan))
    midnight = datetime(2026, 12, 11, tzinfo=ZONEINFO)
    assert midnight.astimezone(UTC).date() == ISSUE
    forbidden = Mock(side_effect=AssertionError("Out of window"))
    expired = _dispatch(store, forbidden, forbidden, now=lambda: midnight)
    assert expired.status == "expired" and expired.reason == "window"
    forbidden.assert_not_called()


def test_hard_refresh_error_is_terminal_and_never_releases_forecasts(tmp_path, plan):
    store = DeferredIssueStore(tmp_path)
    store.register(plan, _receipt(tmp_path, plan))
    refresh = Mock(side_effect=RuntimeError("synthetic private diagnostic"))
    forbidden = Mock(side_effect=AssertionError("Refresh failed"))
    result = _dispatch(store, refresh, forbidden)
    assert result.status == "error" and result.reason == "refresh_failed"
    assert _dispatch(store, forbidden, forbidden) == result
    forbidden.assert_not_called()


def test_ready_reply_without_active_receipt_cannot_dispatch(tmp_path, plan):
    store = DeferredIssueStore(tmp_path)
    store.register(plan, _receipt(tmp_path, plan))
    forbidden = Mock(side_effect=AssertionError("No valid weather"))
    result = _dispatch(store, Mock(return_value=RefreshResult.READY), forbidden)
    assert result.status == "error" and result.reason == "readiness_mismatch"
    forbidden.assert_not_called()


def test_model_reader_can_defer_after_readiness_check(tmp_path, plan):
    store = DeferredIssueStore(tmp_path)
    plan = replace(plan, units=(DAY,))
    store.register(plan, _receipt(tmp_path, plan))
    _ready(tmp_path, plan)
    refresh = Mock(side_effect=AssertionError("Weather appeared ready at dispatch"))
    retry = Mock(side_effect=WeatherNotReady("Concurrent write"))
    result = _dispatch(store, refresh, retry)
    assert result.status == "pending"
    assert result.outstanding == ((DAY, "weather"),)
    refresh.assert_not_called()


def test_budget_can_end_between_verified_exact_units(tmp_path, plan):
    store = DeferredIssueStore(tmp_path)
    store.register(plan, _receipt(tmp_path, plan))
    _ready(tmp_path, plan)
    timestamp = 0
    forbidden = Mock(side_effect=AssertionError("No refresh required"))

    def recover(frozen, unit, seconds):
        nonlocal timestamp
        assert unit == DAY and 0 < seconds <= 2
        timestamp = 3
        return RecoveryResult.VERIFIED

    result = _dispatch(store, forbidden, recover, budget_seconds=2, monotonic=lambda: timestamp)
    assert result.status == "pending" and result.reason == "budget"
    assert tuple(unit for unit, _ in result.outstanding) == (PENTAD, DECAD, LT)
    forbidden.assert_not_called()


def test_malformed_progress_cannot_drop_or_reassign_units(tmp_path, plan):
    store = DeferredIssueStore(tmp_path)
    store.register(plan, _receipt(tmp_path, plan))
    file = tmp_path / "recap_weather" / "deferred" / f"{ISSUE}.json"
    data = json.loads(file.read_text())
    data["plan"]["units"][0]["sources"] = "invalid"
    file.write_text(json.dumps(data))
    forbidden = Mock(side_effect=AssertionError("Malformed plan"))
    with pytest.raises(ValueError, match="Invalid deferred"):
        _dispatch(store, forbidden, forbidden)
    forbidden.assert_not_called()


def test_contention_reports_pending_without_running_callbacks(tmp_path, plan):
    store = DeferredIssueStore(tmp_path)
    store.register(plan, _receipt(tmp_path, plan))
    forbidden = Mock(side_effect=AssertionError("Another dispatcher owns this lease"))
    with store._lock() as acquired:
        assert acquired
        result = _dispatch(DeferredIssueStore(tmp_path), forbidden, forbidden)
    assert result.status == "pending" and result.reason == "locked"
    forbidden.assert_not_called()


def test_recovery_can_take_real_reader_lease_with_explicit_issue(tmp_path, plan):
    store = DeferredIssueStore(tmp_path)
    plan = replace(plan, units=(DAY,))
    store.register(plan, _receipt(tmp_path, plan))
    _ready(tmp_path, plan)
    forbidden = Mock(side_effect=AssertionError("No refresh required"))

    def recover(frozen, unit, seconds):
        assert 0 < seconds <= 30 and unit == DAY
        with RecapWeatherState(tmp_path).reader(
            frozen.issue_date, frozen.first_day, frozen.last_day, frozen.streams
        ) as acquired:
            assert acquired.issue_date == ISSUE
        return RecoveryResult.VERIFIED

    assert _dispatch(store, forbidden, recover).status == "complete"
    forbidden.assert_not_called()


def test_same_issue_from_other_backend_forces_refresh_before_recovery(tmp_path, plan):
    store = DeferredIssueStore(tmp_path)
    store.register(plan, _receipt(tmp_path, plan))
    wrong_backend = api_weather_backend("http://other.example.test:8000")
    _ready(tmp_path, plan, generation=f"{wrong_backend}.test-generation")
    recover = Mock(side_effect=AssertionError("Cannot compute from unverified backend"))
    refresh = Mock(return_value=RefreshResult.PENDING)

    result = _dispatch(store, refresh, recover)
    assert result.status == "pending" and result.reason == "weather"
    recover.assert_not_called()
    refresh.assert_called_once()
