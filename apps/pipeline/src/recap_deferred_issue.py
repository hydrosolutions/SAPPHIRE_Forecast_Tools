"""Durable dispatch for explicitly authorized, same-day Recap forecast recovery."""

from __future__ import annotations

import calendar
import json
import math
import os
import re
import tempfile
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
from datetime import UTC, date, datetime
from enum import Enum
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo

from recap_weather_state import (
    RecapWeatherState,
    WeatherGeneration,
    WeatherNotReady,
    valid_weather_backend,
)

_VERSION = 1
_MAX_JSON_BYTES = 1_000_000
_MAX_UNITS = 4096
_TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
_STREAMS = frozenset({"weather", "ensemble", "snow"})
_WORK_KINDS = frozenset({"day", "pentad", "decad", "long_term"})
_STATUSES = frozenset({"pending", "complete", "expired", "error"})

SCHEDULED_MORNING_ATTEMPT_PREFIX = "morning-"
SCHEDULED_MORNING_ORIGIN = "scheduled_morning"


class RefreshResult(str, Enum):
    READY = "ready"
    PENDING = "pending"
    ERROR = "error"


class RecoveryResult(str, Enum):
    VERIFIED = "verified"
    WEATHER = "weather"
    RUNOFF = "runoff"
    SOURCES = "sources"
    BUDGET = "budget"
    ERROR = "error"


class ReplayCleanupUnconfirmed(RuntimeError):
    """The writer may still be active after the replay process tried to stop it."""


@dataclass(frozen=True)
class RecoveryScope:
    """One exact product from the deployment's configured station and model scope."""

    kind: Literal["day", "pentad", "decad", "long_term"]
    model: str
    station: str
    mode: str | None = None
    sources: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.kind not in _WORK_KINDS or not all(
            _label(value) for value in (self.model, self.station)
        ):
            raise ValueError("Invalid deferred forecast unit")
        if (self.mode is not None) != (self.kind == "long_term") or (
            self.mode is not None and not _label(self.mode)
        ):
            raise ValueError("Only long-term recovery can carry a configured mode")
        if (
            not isinstance(self.sources, tuple)
            or len(self.sources) > 64
            or any(not _label(source) for source in self.sources)
            or len(set(self.sources)) != len(self.sources)
            or (self.kind == "day" and self.sources)
            or (self.kind in ("pentad", "decad") and not self.sources)
        ):
            raise ValueError("Invalid explicit forecast source scope")


@dataclass(frozen=True)
class DeferredIssuePlan:
    """Immutable work, input requirements, and local retry window from the morning run."""

    issue_date: date
    destination_scope: str
    backend_identity: str
    timezone: str
    morning_attempt: str
    first_day: date
    last_day: date
    streams: frozenset[str]
    retry_after: datetime
    retry_until: datetime
    max_refresh_attempts: int
    units: tuple[RecoveryScope, ...]

    def __post_init__(self) -> None:
        if any(type(day) is not date for day in (self.issue_date, self.first_day, self.last_day)):
            raise ValueError("Deferred issue and coverage must be calendar dates")
        if not self.first_day <= self.issue_date <= self.last_day:
            raise ValueError("Deferred weather coverage must include its issue")
        if not _token(self.destination_scope) or not _token(self.morning_attempt):
            raise ValueError("Deferred destination and attempt must be opaque tokens")
        if not valid_weather_backend(self.backend_identity):
            raise ValueError("Deferred retry requires the configured weather backend identity")
        if not isinstance(self.streams, frozenset) or not ({"weather"} <= self.streams <= _STREAMS):
            raise ValueError("Deferred weather requires a valid stream set including weather")
        if not isinstance(self.timezone, str) or len(self.timezone) > 128:
            raise ValueError("An IANA deployment timezone is required")
        zone = ZoneInfo(self.timezone)
        for field in ("retry_after", "retry_until"):
            timestamp = _utc(getattr(self, field))
            if timestamp.astimezone(zone).date() != self.issue_date:
                raise ValueError("Retry bounds must belong to the hydrological issue date")
            object.__setattr__(self, field, timestamp)
        if self.retry_after >= self.retry_until:
            raise ValueError("Retry window must have positive duration")
        if type(self.max_refresh_attempts) is not int or not 1 <= self.max_refresh_attempts <= 96:
            raise ValueError("Retry plan requires a bounded weather refresh count")
        if (
            not isinstance(self.units, tuple)
            or not 1 <= len(self.units) <= _MAX_UNITS
            or any(not isinstance(unit, RecoveryScope) for unit in self.units)
        ):
            raise ValueError("Retry plan requires a bounded explicit forecast scope")
        identities = {(u.kind, u.model, u.station, u.mode) for u in self.units}
        if len(identities) != len(self.units):
            raise ValueError("Retry plan contains duplicate forecast identities")
        month_end = calendar.monthrange(self.issue_date.year, self.issue_date.month)[1]
        boundaries = {"pentad": {5, 10, 15, 20, 25, month_end}, "decad": {10, 20, month_end}}
        if any(
            unit.kind in boundaries and self.issue_date.day not in boundaries[unit.kind]
            for unit in self.units
        ):
            raise ValueError("Retry scope includes an unscheduled short-term period")


@dataclass(frozen=True)
class DispatchResult:
    status: Literal["pending", "complete", "expired", "error"]
    issue_date: date
    outstanding: tuple[tuple[RecoveryScope, str], ...]
    reason: str | None = None
    required_window: tuple[date, date] | None = None
    admitted_cycle: datetime | None = None


_RecoverBatch = Callable[
    [DeferredIssuePlan, tuple[RecoveryScope, ...], float], Mapping[RecoveryScope, RecoveryResult]
]


@dataclass(frozen=True)
class _Progress:
    plan: DeferredIssuePlan
    outstanding: tuple[tuple[int, str], ...]
    refresh_attempts: int = 0
    status: Literal["pending", "complete", "expired", "error"] = "pending"
    reason: str | None = None
    admitted_cycle: str | None = None
    scheduled: bool = False

    def result(self) -> DispatchResult:
        outstanding = tuple((self.plan.units[index], reason) for index, reason in self.outstanding)
        return DispatchResult(
            self.status,
            self.plan.issue_date,
            outstanding,
            self.reason,
            (self.plan.first_day, self.plan.last_day),
            datetime.fromisoformat(self.admitted_cycle)
            if self.admitted_cycle is not None
            else None,
        )


def _label(value: object) -> bool:
    return (
        isinstance(value, str)
        and 0 < len(value) <= 128
        and value.strip() == value
        and value.isprintable()
    )


def _token(value: object) -> bool:
    return isinstance(value, str) and _TOKEN.fullmatch(value) is not None


def _utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("A timezone-aware retry time is required")
    return value.astimezone(UTC)


def _unique_fields(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate keys in retry data")
    return result


def _load_json(path: Path) -> dict:
    with path.open("rb") as stream:
        payload = stream.read(_MAX_JSON_BYTES + 1)
    if len(payload) > _MAX_JSON_BYTES:
        raise ValueError("Deferred retry file exceeds the size limit")
    try:
        record = json.loads(payload, object_pairs_hook=_unique_fields)
    except (ValueError, RecursionError):
        raise ValueError("Invalid deferred retry JSON") from None
    if not isinstance(record, dict):
        raise ValueError("Invalid deferred retry record")
    return record


def _encode(progress: _Progress) -> dict:
    document = asdict(progress)
    if not progress.scheduled:
        del document["scheduled"]
    plan = document["plan"]
    for name in ("issue_date", "first_day", "last_day", "retry_after", "retry_until"):
        plan[name] = plan[name].isoformat()
    plan["streams"] = sorted(plan["streams"])
    document["version"] = _VERSION
    return document


def _decode(document: dict) -> _Progress:
    try:
        source = dict(document)
        if type(source["version"]) is not int or source.pop("version") != _VERSION:
            raise ValueError
        plan = dict(source.pop("plan"))
        for name in ("issue_date", "first_day", "last_day"):
            plan[name] = date.fromisoformat(plan[name])
        for name in ("retry_after", "retry_until"):
            plan[name] = datetime.fromisoformat(plan[name])
        if not isinstance(plan["streams"], list) or len(plan["streams"]) != len(
            set(plan["streams"])
        ):
            raise ValueError
        plan["streams"] = frozenset(plan["streams"])
        if not isinstance(plan["units"], list) or any(
            not isinstance(unit, dict) or not isinstance(unit.get("sources"), list)
            for unit in plan["units"]
        ):
            raise ValueError
        plan["units"] = tuple(
            RecoveryScope(**(unit | {"sources": tuple(unit["sources"])})) for unit in plan["units"]
        )
        saved_plan = DeferredIssuePlan(**plan)
        raw = source["outstanding"]
        if not isinstance(raw, list):
            raise ValueError
        outstanding = tuple((index, reason) for index, reason in raw)
        source.setdefault("scheduled", False)
        valid_reasons = {"scheduled", "weather", "runoff", "sources", "budget"}
        if source["scheduled"] and source["status"] == "error":
            valid_reasons.add("error")
        if (
            len({index for index, _ in outstanding}) != len(outstanding)
            or any(
                type(index) is not int
                or not 0 <= index < len(saved_plan.units)
                or reason not in valid_reasons
                for index, reason in outstanding
            )
            or source["status"] not in _STATUSES
            or type(source["scheduled"]) is not bool
            or (source["status"] == "complete") != (not outstanding)
            or type(source["refresh_attempts"]) is not int
            or not 0 <= source["refresh_attempts"] <= saved_plan.max_refresh_attempts
            or (source["reason"] is not None and not _token(source["reason"]))
        ):
            raise ValueError
        if source["admitted_cycle"] is not None:
            cycle = datetime.fromisoformat(source["admitted_cycle"])
            if cycle.utcoffset() != UTC.utcoffset(cycle):
                raise ValueError
        source["outstanding"] = outstanding
        return _Progress(saved_plan, **source)
    except (TypeError, ValueError, KeyError):
        raise ValueError("Invalid deferred retry plan or progress") from None


class DeferredIssueStore:
    """Private per-issue plan storage and an exclusive local dispatch lease."""

    def __init__(self, intermediate_dir: str | os.PathLike[str]) -> None:
        root = Path(intermediate_dir) / "recap_weather"
        self._directory = root / "deferred"
        self._attempts = root / "attempts"
        self._weather = RecapWeatherState(intermediate_dir)

    @contextmanager
    def _lock(self) -> Iterator[bool]:
        import fcntl

        self._directory.mkdir(parents=True, mode=0o700, exist_ok=True)
        fd = os.open(self._directory / "dispatch.lock", os.O_RDWR | os.O_CREAT, 0o600)
        with os.fdopen(fd, "r+b") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                yield False
                return
            yield True

    def _path(self, issue_date: date) -> Path:
        if type(issue_date) is not date:
            raise ValueError("An explicit hydrological issue date is required")
        return self._directory / f"{issue_date.isoformat()}.json"

    def _read_progress(self, issue_date: date) -> _Progress | None:
        try:
            progress = _decode(_load_json(self._path(issue_date)))
        except FileNotFoundError:
            return None
        if progress.plan.issue_date != issue_date:
            raise ValueError("Deferred retry does not match its stored issue date")
        return progress

    def inspect(self, issue_date: date) -> tuple[DeferredIssuePlan, DispatchResult] | None:
        """Read the registered plan and progress from the same atomic snapshot."""
        progress = self._read_progress(issue_date)
        if progress is None:
            return None
        return progress.plan, progress.result()

    def inspect_scheduled(
        self, issue_date: date
    ) -> tuple[DeferredIssuePlan, DispatchResult] | None:
        """Read progress only for an issue authorized by scheduled registration."""
        self._validate_scheduled_plan_path(issue_date)
        progress = self._read_progress(issue_date)
        if progress is None:
            return None
        self._validate_scheduled_progress(progress)
        return progress.plan, progress.result()

    def reserved_issue_dates(
        self, validate: Callable[[DeferredIssuePlan], None], *, scheduled: bool = False
    ) -> tuple[date, ...]:
        """Find dates still reserved for registered work, including unresolved terminal plans."""
        if self._directory.is_symlink() or (scheduled and self._directory.parent.is_symlink()):
            raise ValueError("Invalid deferred retry plan directory")
        try:
            paths = sorted(path for path in self._directory.iterdir() if path.suffix == ".json")
        except FileNotFoundError:
            return ()
        reserved = []
        for path in paths:
            issue = date.fromisoformat(path.stem)
            if path.is_symlink() or path.stem != issue.isoformat():
                raise ValueError("Invalid deferred retry plan path")
            progress = self._read_progress(issue)
            if progress is None:
                raise ValueError("Deferred retry plan disappeared during inspection")
            if not progress.outstanding or (scheduled and not progress.scheduled):
                continue
            if scheduled:
                self._validate_scheduled_progress(progress)
                if progress.reason == "cleanup_unconfirmed":
                    raise ReplayCleanupUnconfirmed("A previous replay writer may still be active")
            validate(progress.plan)
            reserved.append(issue)
        return tuple(reserved)

    def find_scheduled_deferral(
        self,
        issue_date: date,
        *,
        backend_identity: str,
        first_day: date,
        last_day: date,
        streams: frozenset[str],
    ) -> Path | None:
        """Find a matching automatic morning weather receipt without changing state."""
        plan_path = self._path(issue_date)
        if (
            not valid_weather_backend(backend_identity)
            or type(first_day) is not date
            or type(last_day) is not date
            or not first_day <= issue_date <= last_day
            or not isinstance(streams, frozenset)
            or not {"weather"} <= streams <= _STREAMS
        ):
            raise ValueError("Expected an exact scheduled weather request")

        directory = self._attempts / issue_date.isoformat()
        try:
            registered = _decode(_load_json(plan_path)).plan
        except FileNotFoundError:
            paths = sorted(directory.glob(f"{SCHEDULED_MORNING_ATTEMPT_PREFIX}*.json"))
        else:
            # A second morning attempt cannot replace the receipt which authorized
            # an existing plan, even if the original receipt is now unavailable.
            paths = [directory / f"{registered.morning_attempt}.json"]

        for path in paths:
            if self._matches_scheduled_receipt(
                path, issue_date, backend_identity, first_day, last_day, streams, path.stem
            ):
                return path
        return None

    def _matches_scheduled_receipt(
        self, path, issue, backend, first_day, last_day, streams, attempt
    ) -> bool:
        directory = self._attempts / issue.isoformat()
        if (
            not attempt.startswith(SCHEDULED_MORNING_ATTEMPT_PREFIX)
            or not _token(attempt)
            or path.absolute() != (directory / f"{attempt}.json").absolute()
            or any(
                candidate.is_symlink()
                for candidate in (path, directory, self._attempts, self._attempts.parent)
            )
            or not path.is_file()
        ):
            return False
        try:
            receipt = _load_json(path)
        except (OSError, ValueError):
            return False
        expected = {
            "origin": SCHEDULED_MORNING_ORIGIN,
            "status": "DEFERRED",
            "backend_identity": backend,
            "issue_date": issue.isoformat(),
            "first_day": first_day.isoformat(),
            "last_day": last_day.isoformat(),
            "attempt_id": attempt,
        }
        receipt_streams = receipt.get("streams")
        return (
            all(receipt.get(key) == value for key, value in expected.items())
            and "generation" in receipt
            and receipt["generation"] is None
            and type(receipt.get("snow_failed", False)) is bool
            and isinstance(receipt_streams, list)
            and all(isinstance(stream, str) for stream in receipt_streams)
            and len(receipt_streams) == len(streams)
            and set(receipt_streams) == streams
        )

    def _validate_scheduled_receipt(self, plan: DeferredIssuePlan, path: Path) -> None:
        if not self._matches_scheduled_receipt(
            path,
            plan.issue_date,
            plan.backend_identity,
            plan.first_day,
            plan.last_day,
            plan.streams,
            plan.morning_attempt,
        ):
            raise ValueError("Scheduled morning receipt does not authorize this exact retry plan")

    def _validate_scheduled_progress(self, progress: _Progress) -> None:
        if not progress.scheduled:
            raise ValueError("Deferred retry plan was not registered by the scheduled path")
        plan = progress.plan
        directory = self._attempts / plan.issue_date.isoformat()
        self._validate_scheduled_receipt(plan, directory / f"{plan.morning_attempt}.json")

    def _validate_scheduled_plan_path(self, issue_date: date) -> None:
        if any(
            path.is_symlink()
            for path in (self._path(issue_date), self._directory, self._directory.parent)
        ):
            raise ValueError("Invalid scheduled deferred retry plan path")

    def _save(self, progress: _Progress) -> None:
        payload = json.dumps(_encode(progress), separators=(",", ":")).encode("utf-8")
        if len(payload) > _MAX_JSON_BYTES:
            raise ValueError("Deferred retry plan exceeds the size limit")
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(dir=self._directory, delete=False) as stream:
                temporary = Path(stream.name)
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, self._path(progress.plan.issue_date))
            temporary = None
            for directory in (self._directory, self._directory.parent):
                fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def register(self, plan: DeferredIssuePlan, attempt_receipt: str | os.PathLike[str]) -> None:
        """Freeze the exact work only from a matching persisted morning DEFERRED receipt."""
        path = Path(attempt_receipt).resolve()
        attempt_dir = (self._attempts / plan.issue_date.isoformat()).resolve()
        if path.parent != attempt_dir or path.suffix != ".json":
            raise ValueError("Expected a local Luigi weather attempt receipt for this issue")
        receipt = _load_json(path)
        streams = receipt.get("streams")
        if (
            receipt.get("status") != "DEFERRED"
            or "generation" not in receipt
            or receipt["generation"] is not None
            or receipt.get("attempt_id") != plan.morning_attempt
            or receipt.get("backend_identity") != plan.backend_identity
            or receipt.get("issue_date") != plan.issue_date.isoformat()
            or receipt.get("first_day") != plan.first_day.isoformat()
            or receipt.get("last_day") != plan.last_day.isoformat()
            or not isinstance(streams, list)
            or any(not isinstance(stream, str) for stream in streams)
            or len(streams) != len(plan.streams)
            or set(streams) != plan.streams
        ):
            raise ValueError("Morning weather receipt does not authorize this exact retry plan")

        self._register(plan, scheduled=False)

    def register_scheduled(
        self, plan: DeferredIssuePlan, attempt_receipt: str | os.PathLike[str]
    ) -> None:
        """Register a scheduled plan only from the exact deferred morning attempt."""
        self._validate_scheduled_plan_path(plan.issue_date)
        self._validate_scheduled_receipt(plan, Path(attempt_receipt))
        self._register(plan, scheduled=True)

    def _register(self, plan: DeferredIssuePlan, *, scheduled: bool) -> None:
        with self._lock() as acquired:
            if not acquired:
                raise BlockingIOError("Deferred retry store is in use")
            try:
                prior = _decode(_load_json(self._path(plan.issue_date)))
            except FileNotFoundError:
                self._save(
                    _Progress(
                        plan,
                        tuple((index, "scheduled") for index in range(len(plan.units))),
                        scheduled=scheduled,
                    )
                )
            else:
                if prior.plan != plan or (scheduled and not prior.scheduled):
                    raise ValueError("The issue already has a different frozen retry plan")

    def _ready(self, plan: DeferredIssuePlan) -> WeatherGeneration | None:
        generation = self._weather.ready()
        if (
            generation is not None
            and generation.matches_backend(plan.backend_identity)
            and generation.covers(plan.issue_date, plan.first_day, plan.last_day, plan.streams)
        ):
            return generation
        return None

    def _finish(self, progress: _Progress, status, reason: str) -> DispatchResult:
        progress = replace(progress, status=status, reason=reason)
        self._save(progress)
        return progress.result()

    def dispatch(
        self,
        issue_date: date,
        destination_scope: str,
        timezone: str,
        *,
        refresh: Callable[[DeferredIssuePlan, float], RefreshResult],
        recover: Callable[[DeferredIssuePlan, RecoveryScope, float], RecoveryResult],
        budget_seconds: float,
        max_units: int,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
        monotonic: Callable[[], float] = time.monotonic,
    ) -> DispatchResult:
        """Refresh once if needed, then run a bounded subset of exact pending units.

        Recovery callbacks must use the passed issue at the actual model readers,
        honor their time budget, and return VERIFIED only after protected read-back.
        Forecast-writer coordination and maintenance admission belong to the caller.
        """

        def recover_one(plan, units, remaining):
            unit = units[0]
            return {unit: recover(plan, unit, remaining)}

        return self._dispatch(
            issue_date,
            destination_scope,
            timezone,
            refresh,
            recover_one,
            budget_seconds,
            max_units,
            now,
            monotonic,
            scheduled=False,
        )

    def dispatch_scheduled(
        self,
        issue_date: date,
        destination_scope: str,
        timezone: str,
        *,
        refresh: Callable[[DeferredIssuePlan, float], RefreshResult],
        recover_batch: _RecoverBatch,
        budget_seconds: float,
        max_units: int,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
        monotonic: Callable[[], float] = time.monotonic,
    ) -> DispatchResult:
        """Record each child batch together before admitting another child.

        The callback receives the remaining admitted units and returns the
        outcomes of one bounded child batch, including its first offered unit.
        VERIFIED requires the same protected read-back as single-unit dispatch.
        """
        self._validate_scheduled_plan_path(issue_date)
        return self._dispatch(
            issue_date,
            destination_scope,
            timezone,
            refresh,
            recover_batch,
            budget_seconds,
            max_units,
            now,
            monotonic,
            scheduled=True,
        )

    def _dispatch(
        self,
        issue_date,
        destination_scope,
        timezone,
        refresh,
        recover_batch,
        budget_seconds,
        max_units,
        now,
        monotonic,
        *,
        scheduled,
    ) -> DispatchResult:
        path = self._path(issue_date)
        if (
            type(budget_seconds) not in (int, float)
            or not math.isfinite(budget_seconds)
            or budget_seconds <= 0
            or type(max_units) is not int
            or not 1 <= max_units <= _MAX_UNITS
        ):
            raise ValueError("Positive invocation budgets are required")
        deadline = monotonic() + budget_seconds

        with self._lock() as acquired:
            if not acquired:
                return DispatchResult("pending", issue_date, (), "locked")
            progress = _decode(_load_json(path))
            if scheduled:
                self._validate_scheduled_progress(progress)
            elif progress.scheduled:
                raise ValueError("Scheduled plans require scheduled dispatch")
            plan = progress.plan
            if (
                plan.issue_date != issue_date
                or plan.destination_scope != destination_scope
                or plan.timezone != timezone
            ):
                raise ValueError("Deferred retry does not match the requested issue and deployment")

            wall_time = _utc(now())
            if wall_time.astimezone(ZoneInfo(timezone)).date() < plan.issue_date:
                raise ValueError("Deferred retry issue is ahead of the deployment's calendar date")
            if progress.status != "pending":
                return progress.result()
            if wall_time < plan.retry_after:
                return replace(progress, reason="before_window").result()

            def remaining() -> float:
                return min(deadline - monotonic(), (plan.retry_until - _utc(now())).total_seconds())

            def yield_pending(reason: str) -> DispatchResult:
                if _utc(now()) >= plan.retry_until:
                    return self._finish(progress, "expired", "window")
                return replace(progress, reason=reason).result()

            if remaining() <= 0:
                return yield_pending("budget")

            if not self._ready(plan):
                if progress.refresh_attempts == plan.max_refresh_attempts:
                    return self._finish(progress, "expired", "attempt_limit")
                progress = replace(progress, refresh_attempts=progress.refresh_attempts + 1)
                self._save(progress)
                seconds_left = remaining()
                if seconds_left <= 0:
                    return yield_pending("budget")
                try:
                    outcome = refresh(plan, seconds_left)
                except ReplayCleanupUnconfirmed:
                    return self._finish(progress, "error", "cleanup_unconfirmed")
                except Exception:
                    return self._finish(progress, "error", "refresh_failed")
                if not isinstance(outcome, RefreshResult) or outcome == RefreshResult.ERROR:
                    return self._finish(progress, "error", "refresh_failed")
                if not self._ready(plan):
                    if outcome == RefreshResult.READY:
                        return self._finish(progress, "error", "readiness_mismatch")
                    return yield_pending("weather")

            admitted_units = {
                plan.units[index]: index for index, _ in progress.outstanding[:max_units]
            }
            while admitted_units:
                admitted = self._ready(plan)
                if admitted is None:
                    return yield_pending("weather")
                seconds_left = remaining()
                if seconds_left <= 0:
                    return yield_pending("budget")
                first_unit = next(iter(admitted_units))
                offered = tuple(admitted_units) if scheduled else (first_unit,)
                try:
                    outcomes = recover_batch(plan, offered, seconds_left)
                except WeatherNotReady:
                    outcomes = {first_unit: RecoveryResult.WEATHER}
                except ReplayCleanupUnconfirmed:
                    return self._finish(progress, "error", "cleanup_unconfirmed")
                except Exception:
                    return self._finish(progress, "error", "recovery_failed")
                if (
                    not isinstance(outcomes, Mapping)
                    or first_unit not in outcomes
                    or any(unit not in admitted_units for unit in outcomes)
                    or any(not isinstance(outcome, RecoveryResult) for outcome in outcomes.values())
                ):
                    return self._finish(progress, "error", "recovery_failed")

                failed = RecoveryResult.ERROR in outcomes.values()
                if failed and not scheduled:
                    return self._finish(progress, "error", "recovery_failed")
                processed = {
                    admitted_units.pop(unit): outcomes[unit] for unit in offered if unit in outcomes
                }
                outstanding = tuple(
                    item for item in progress.outstanding if item[0] not in processed
                ) + tuple(
                    (index, outcome.value)
                    for index, outcome in processed.items()
                    if outcome != RecoveryResult.VERIFIED
                )
                progress = replace(
                    progress, outstanding=outstanding, admitted_cycle=admitted.cycle.isoformat()
                )
                if not outstanding:
                    return self._finish(progress, "complete", "verified")
                if failed:
                    return self._finish(progress, "error", "recovery_failed")
                self._save(progress)

            return yield_pending("work_remaining")
