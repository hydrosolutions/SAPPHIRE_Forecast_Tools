import json
import os
import subprocess
import sys
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path

import pytest
import recap_weather_state
from recap_weather_state import (
    RecapWeatherState,
    StaleWeatherGeneration,
    WeatherGeneration,
    WeatherNotReady,
    WeatherReadRequest,
    requested_weather_issue,
    uses_recap_weather,
)

ISSUE = date(2026, 12, 10)
CYCLE = datetime(2026, 12, 10, tzinfo=UTC)
FIRST = ISSUE - timedelta(days=2)
LAST = ISSUE + timedelta(days=11)
WEATHER = frozenset({"weather"})


@pytest.fixture
def state(tmp_path):
    return RecapWeatherState(tmp_path)


@pytest.fixture
def generation():
    return WeatherGeneration(ISSUE, CYCLE, FIRST, LAST, WEATHER, "attempt-a")


@pytest.mark.parametrize(
    ("provider", "organization", "expected"),
    [
        (None, " kghm ", True),
        (" ", "tjhm", False),
        (" ReCaP ", None, True),
        ("LEGACY", "kghm", False),
    ],
)
def test_provider_resolution(provider, organization, expected):
    assert uses_recap_weather(provider, organization) is expected


def test_invalid_provider():
    with pytest.raises(ValueError, match="SAPPHIRE_DG_PROVIDER"):
        uses_recap_weather("other", "kghm")


def test_read_opt_in_requires_recaps_exact_forecast_issue(monkeypatch):
    monkeypatch.setenv("ieasyhydroforecast_organization", "kghm")
    monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", "legacy")
    assert requested_weather_issue(None) is None
    with pytest.raises(ValueError, match="requires the Recap provider"):
        requested_weather_issue(ISSUE.isoformat(), ISSUE)
    monkeypatch.delenv("SAPPHIRE_DG_PROVIDER")
    assert requested_weather_issue(ISSUE.isoformat(), ISSUE) == ISSUE
    with pytest.raises(ValueError, match="ISO issue date"):
        requested_weather_issue("20261210")
    with pytest.raises(ValueError, match="does not match the forecast issue"):
        requested_weather_issue(ISSUE.isoformat(), ISSUE + timedelta(days=1))


def test_reader_requires_declared_station_even_if_others_cover_the_window():
    import pandas as pd

    frame = pd.DataFrame({"date": pd.date_range(FIRST, LAST), "code": "00014", "P": 1.0, "T": 2.0})
    WeatherReadRequest(ISSUE, FIRST, LAST, (14,)).verify_snapshot(frame)
    with pytest.raises(ValueError, match="required paired input coverage"):
        WeatherReadRequest(ISSUE, FIRST, LAST, (14, 23)).verify_snapshot(frame)


@pytest.mark.parametrize(
    "changes",
    [
        {"issue_date": CYCLE},
        {"first_day": ISSUE + timedelta(days=1)},
        {"last_day": ISSUE - timedelta(days=1)},
        {"cycle": CYCLE.replace(tzinfo=None)},
        {"cycle": CYCLE.astimezone(timezone(timedelta(hours=6)))},
        {"cycle": CYCLE + timedelta(hours=12)},
        {"cycle": CYCLE - timedelta(hours=6)},
        {"cycle": CYCLE - timedelta(days=2)},
        {"published_at": CYCLE.replace(tzinfo=None)},
        {"streams": frozenset()},
        {"streams": frozenset({"weather", "unknown"})},
        {"generation": ""},
        {"generation": "a" * 129},
        {"generation": "bad/token"},
    ],
)
def test_invalid_generation_is_rejected(generation, changes):
    with pytest.raises(ValueError):
        replace(generation, **changes)


@pytest.mark.parametrize("hours_back", [0, 12, 24])
def test_accepts_only_supported_cycle_offsets_across_year_boundary(generation, hours_back):
    issue = date(2027, 1, 1)
    cycle = datetime(2027, 1, 1, tzinfo=UTC) - timedelta(hours=hours_back)
    candidate = replace(generation, issue_date=issue, cycle=cycle, first_day=issue, last_day=issue)
    assert candidate.cycle == cycle


def test_coverage_checks_exact_issue_window_and_streams(generation):
    assert generation.covers(ISSUE, FIRST, LAST, WEATHER)
    assert generation.covers(ISSUE, ISSUE, ISSUE, WEATHER)
    assert not generation.covers(ISSUE - timedelta(days=1), FIRST, LAST, WEATHER)
    assert not generation.covers(ISSUE, FIRST - timedelta(days=1), LAST, WEATHER)
    assert not generation.covers(ISSUE, FIRST, LAST + timedelta(days=1), WEATHER)
    assert not generation.covers(ISSUE, LAST, FIRST, WEATHER)
    assert not generation.covers(ISSUE, FIRST, LAST, {"weather", "ensemble"})
    assert replace(generation, streams=frozenset({"weather", "ensemble", "snow"})).covers(
        ISSUE, FIRST, LAST, {"weather", "snow"}
    )


def test_legacy_completion_marker_cannot_satisfy_recaps_reader(state, tmp_path):
    legacy_dir = tmp_path / "marker_files"
    legacy_dir.mkdir()
    (legacy_dir / f"preprocessing_gateway_{ISSUE}.marker").write_text("success\n")
    assert state.ready() is None
    with pytest.raises(WeatherNotReady):
        with state.reader(ISSUE, FIRST, LAST, WEATHER):
            pytest.fail("reader entered with only a legacy marker")


def test_writer_requires_begin_and_releases_its_handle(state, generation):
    with state.writer() as writer:
        with pytest.raises(ValueError, match="pending"):
            writer.publish(generation)
        writer.begin(generation)
        assert state.ready() is None
        writer.publish(generation)
    receipt = state.ready()
    assert receipt is not None
    assert receipt.published_at is not None and receipt.published_at.tzinfo is UTC
    assert replace(receipt, published_at=None) == generation
    with pytest.raises(RuntimeError, match="outside"):
        writer.begin(generation)


def test_new_issue_replaces_the_only_active_receipt(state, generation, tmp_path):
    tomorrow = ISSUE + timedelta(days=1)
    next_generation = replace(
        generation, issue_date=tomorrow, cycle=CYCLE + timedelta(days=1), generation="attempt-b"
    )
    with state.writer() as writer:
        writer.begin(generation)
        writer.publish(generation)
        writer.begin(next_generation)
        assert state.ready() is None
        writer.publish(next_generation)

    with pytest.raises(WeatherNotReady):
        with state.reader(ISSUE, FIRST, LAST, WEATHER):
            pytest.fail("reader saw the previous issue after replacement")
    with state.reader(tomorrow, FIRST, LAST, WEATHER) as active:
        assert active.generation == "attempt-b"
    assert sorted(path.name for path in (tmp_path / "recap_weather").iterdir()) == [
        "active.json",
        "active.lock",
    ]


@pytest.mark.parametrize("previous_ready", [False, True])
@pytest.mark.parametrize("age_field", ["issue_date", "cycle"])
def test_stale_begin_preserves_active_record(
    state, generation, tmp_path, previous_ready, age_field
):
    record = tmp_path / "recap_weather" / "active.json"
    stale_issue = ISSUE - timedelta(days=1) if age_field == "issue_date" else ISSUE
    stale = replace(
        generation,
        issue_date=stale_issue,
        cycle=CYCLE - timedelta(days=1),
        generation="stale-attempt",
    )
    with state.writer() as writer:
        writer.begin(generation)
        if previous_ready:
            writer.publish(generation)
        active_bytes = record.read_bytes()
        with pytest.raises(StaleWeatherGeneration):
            writer.begin(stale)
        assert record.read_bytes() == active_bytes


def test_uncaught_publication_error_leaves_pending_across_instances(state, generation, tmp_path):
    with pytest.raises(ValueError, match="pending"):
        with state.writer() as writer:
            writer.begin(generation)
            writer.publish(replace(generation, last_day=LAST - timedelta(days=1)))

    recovered = RecapWeatherState(tmp_path)
    assert recovered.ready() is None
    recovered_generation = replace(generation, generation="retry-attempt")
    with recovered.writer() as writer:
        writer.begin(recovered_generation)
        writer.publish(recovered_generation)
    assert recovered.ready().generation == "retry-attempt"


def test_failed_atomic_promotion_preserves_pending_record(state, generation, tmp_path, monkeypatch):
    with state.writer() as writer:
        writer.begin(generation)
        record_path = tmp_path / "recap_weather" / "active.json"
        pending = record_path.read_bytes()

        def fail_replace(*_args):
            raise OSError("synthetic disk failure")

        with monkeypatch.context() as patch:
            patch.setattr(os, "replace", fail_replace)
            with pytest.raises(OSError, match="disk failure"):
                writer.publish(generation)
        assert record_path.read_bytes() == pending
        assert state.ready() is None
        assert sorted(path.name for path in record_path.parent.iterdir()) == [
            "active.json",
            "active.lock",
        ]
        writer.publish(generation)


def test_pending_rename_is_synced_before_caller_can_mutate(
    state, generation, tmp_path, monkeypatch
):
    directories = []
    directory = tmp_path / "recap_weather"
    replace_sync = recap_weather_state._fsync_directory

    def observe_pending(path):
        assert json.loads((directory / "active.json").read_bytes())["status"] == "PENDING"
        directories.append(path)
        replace_sync(path)

    monkeypatch.setattr(recap_weather_state, "_fsync_directory", observe_pending)
    with state.writer() as writer:
        writer.begin(generation)
        assert directories == [directory, tmp_path]
        writer.publish(generation)

    assert state.ready() is not None


@pytest.mark.parametrize(
    "payload",
    [
        b"legacy plaintext\n",
        b'{"version":',
        b'{"version":1,"version":2}',
        b"x" * 4097,
        b"[" * 1500 + b"]" * 1500,
        b"\xff",
    ],
)
def test_broken_or_unbounded_record_is_not_readable(state, tmp_path, payload):
    record_path = tmp_path / "recap_weather" / "active.json"
    record_path.parent.mkdir()
    record_path.write_bytes(payload)
    assert state.ready() is None


@pytest.mark.parametrize(
    "changed",
    [
        {"version": 99},
        {"version": True},
        {"provider": "legacy"},
        {"status": "unexpected"},
        {"published_at": None},
        {"streams": ["weather", "weather"]},
        {"first_day": "2026-12-32"},
    ],
)
def test_valid_json_with_invalid_fields_is_not_ready(state, generation, tmp_path, changed):
    with state.writer() as writer:
        writer.begin(generation)
        writer.publish(generation)
    record_path = tmp_path / "recap_weather" / "active.json"
    record = json.loads(record_path.read_bytes())
    record.update(changed)
    record_path.write_text(json.dumps(record))
    assert state.ready() is None


def test_ordinary_record_io_errors_propagate(state, tmp_path):
    record_path = tmp_path / "recap_weather" / "active.json"
    record_path.mkdir(parents=True)
    with pytest.raises(IsADirectoryError):
        state.ready()


def test_lock_excludes_writers_while_reader_is_in_context(state, generation, tmp_path):
    flock = pytest.importorskip("fcntl")
    with state.writer() as writer:
        writer.begin(generation)
        writer.publish(generation)
    lock_path = tmp_path / "recap_weather" / "active.lock"
    lock_stat = lock_path.stat()
    with lock_path.open("a+b") as separate_holder:
        with state.reader(ISSUE, FIRST, LAST, WEATHER):
            with pytest.raises(BlockingIOError):
                flock.flock(separate_holder, flock.LOCK_EX | flock.LOCK_NB)
            flock.flock(separate_holder, flock.LOCK_SH | flock.LOCK_NB)
            flock.flock(separate_holder, flock.LOCK_UN)
        flock.flock(separate_holder, flock.LOCK_EX | flock.LOCK_NB)
    assert lock_path.stat().st_ino == lock_stat.st_ino


def test_reader_checks_receipt_while_shared_lock_is_held(state, generation, tmp_path, monkeypatch):
    flock = pytest.importorskip("fcntl")
    with state.writer() as writer:
        writer.begin(generation)
        writer.publish(generation)

    original_ready = state.ready
    lock_path = tmp_path / "recap_weather" / "active.lock"

    def ready_under_lock():
        with lock_path.open("a+b") as other:
            with pytest.raises(BlockingIOError):
                flock.flock(other, flock.LOCK_EX | flock.LOCK_NB)
        return original_ready()

    monkeypatch.setattr(state, "ready", ready_under_lock)
    with state.reader(ISSUE, FIRST, LAST, WEATHER) as receipt:
        assert receipt.generation == generation.generation


def test_pending_survives_process_exit_and_reader_rechecks_after_lock(state, tmp_path):
    pytest.importorskip("fcntl")
    child = """\
import os
import sys
from datetime import UTC, date, datetime
from recap_weather_state import RecapWeatherState, WeatherGeneration

issue = date(2026, 12, 10)
state = RecapWeatherState(sys.argv[1])
with state.writer() as writer:
    writer.begin(WeatherGeneration(
        issue, datetime(2026, 12, 10, tzinfo=UTC), issue, issue,
        frozenset({"weather"}), "child-attempt",
    ))
    os._exit(19)
"""
    result = subprocess.run(
        [sys.executable, "-c", child, str(tmp_path)],
        env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1])},
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 19, result.stderr
    record = json.loads((tmp_path / "recap_weather" / "active.json").read_bytes())
    assert record["status"] == "PENDING"
    assert state.ready() is None
    with pytest.raises(WeatherNotReady):
        with state.reader(ISSUE, ISSUE, ISSUE, WEATHER):
            pytest.fail("reader entered after an interrupted writer")


@pytest.mark.parametrize("was_ready", [False, True])
def test_invalidation_preserves_watermark_and_rejects_old_promotion(
    state, generation, tmp_path, was_ready
):
    with state.writer() as writer:
        writer.begin(generation)
        if was_ready:
            writer.publish(generation)
        writer.invalidate()
        assert state.ready() is None

    with RecapWeatherState(tmp_path).writer() as writer:
        assert state.ready() is None
        with pytest.raises(ValueError, match="pending"):
            writer.publish(generation)
        with pytest.raises(ValueError, match="reuse"):
            writer.begin(generation)
        stale = replace(
            generation, cycle=generation.cycle - timedelta(hours=12), generation="older"
        )
        with pytest.raises(StaleWeatherGeneration):
            writer.begin(stale)
        retry = replace(generation, generation="new-repair")
        writer.begin(retry)
        writer.publish(retry)
    assert state.ready().generation == "new-repair"


def test_coordinated_writer_failure_keeps_invalidated_state(
    state, generation, tmp_path, monkeypatch
):
    monkeypatch.setenv("SAPPHIRE_RECAP_COORDINATED_WEATHER", "true")
    monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", "recap")
    monkeypatch.setenv("ieasyforecast_intermediate_data_path", str(tmp_path))
    with state.writer() as writer:
        writer.begin(generation)
        writer.publish(generation)

    with pytest.raises(RuntimeError, match="synthetic mutation error"):
        with recap_weather_state.coordinated_weather_write():
            assert state.ready() is None
            raise RuntimeError("synthetic mutation error")
    assert RecapWeatherState(tmp_path).ready() is None
    assert (
        json.loads((tmp_path / "recap_weather" / "active.json").read_text())["status"]
        == "INVALIDATED"
    )


@pytest.mark.parametrize(("flag", "provider"), [("false", "invalid"), ("true", "legacy")])
def test_non_recaps_coordinator_does_not_touch_state(tmp_path, monkeypatch, flag, provider):
    monkeypatch.setenv("SAPPHIRE_RECAP_COORDINATED_WEATHER", flag)
    monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", provider)
    monkeypatch.setenv("ieasyforecast_intermediate_data_path", str(tmp_path))
    with recap_weather_state.coordinated_weather_write():
        assert not list(tmp_path.iterdir())


def test_backend_identity_normalizes_only_equivalent_routes(tmp_path, generation):
    api = recap_weather_state.api_weather_backend("https://API.example.test:443/base/")
    assert api == recap_weather_state.api_weather_backend("https://api.example.test/base")
    assert api != recap_weather_state.api_weather_backend("https://other.example.test/base")
    csv = recap_weather_state.csv_weather_backend(tmp_path, tmp_path / "control")
    assert csv == recap_weather_state.csv_weather_backend(
        tmp_path / "other-mount", tmp_path / "other-mount" / "control"
    )
    assert csv != recap_weather_state.csv_weather_backend(tmp_path, tmp_path / "another-control")
    assert not generation.matches_backend(api)
    assert replace(generation, generation=f"{api}.test-generation").matches_backend(api)
    assert not replace(generation, generation=f"{csv}.test-generation").matches_backend(api)
