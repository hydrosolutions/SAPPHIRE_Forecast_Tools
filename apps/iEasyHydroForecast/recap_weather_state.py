"""Coordinate access to one active Recap weather generation on shared local storage."""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from collections.abc import Callable, Iterator, Set
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

_ALLOWED_STREAMS = frozenset({"weather", "ensemble", "snow"})
_GENERATION_TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
_BACKEND_TOKEN = re.compile(r"(api|csv)-[0-9a-f]{24}")
DEFAULT_WEATHER_API_URL = "http://localhost:8000"
_CYCLE_LOOKBACKS = frozenset({timedelta(0), timedelta(hours=12), timedelta(days=1)})
_VERSION = 1
_RecordStatus = Literal["PENDING", "READY", "INVALIDATED"]
_MAX_RECORD_BYTES = 4096
_RECORD_FIELDS = {
    "version",
    "provider",
    "status",
    "issue_date",
    "cycle",
    "first_day",
    "last_day",
    "streams",
    "generation",
    "published_at",
}


class WeatherNotReady(RuntimeError):
    """The active generation does not meet the reader's input requirements."""


class StaleWeatherGeneration(RuntimeError):
    """An older issue or cycle attempted to replace the active generation."""


def uses_recap_weather(provider: str | None, organization: str | None) -> bool:
    """Resolve the gateway provider, including the Kyrgyz deployment default."""
    provider = (provider or "").strip().lower()
    if not provider:
        return (organization or "").strip().lower() == "kghm"
    if provider not in {"recap", "legacy"}:
        raise ValueError("SAPPHIRE_DG_PROVIDER must be 'recap' or 'legacy'")
    return provider == "recap"


def _backend_digest(kind: str, identity: str) -> str:
    return f"{kind}-{hashlib.sha256(identity.encode()).hexdigest()[:24]}"


def api_weather_backend(api_url: str) -> str:
    """Identify exactly the configured API route, without storing the URL."""
    url = urlsplit(api_url)
    if (
        url.scheme not in ("http", "https")
        or not url.hostname
        or url.username is not None
        or url.password is not None
        or url.query
        or url.fragment
    ):
        raise ValueError("Recap weather requires an unambiguous API base URL")
    default_port = 443 if url.scheme == "https" else 80
    port = url.port if url.port is not None else default_port
    return _backend_digest(
        "api", json.dumps((url.scheme, url.hostname, port, url.path.rstrip("/")))
    )


def csv_weather_backend(intermediate_dir, control_dir) -> str:
    """Identify control CSVs by their directory on the shared intermediate volume."""
    try:
        relative = Path(control_dir).resolve().relative_to(Path(intermediate_dir).resolve())
    except ValueError:
        raise ValueError("Recap weather CSVs must be on the shared intermediate volume") from None
    return _backend_digest("csv", relative.as_posix())


def configured_ml_weather_backend(
    intermediate_dir, control_dir, api_client: Callable[[], object]
) -> str:
    """Identify the actual backend selected by the common ML forcing reader."""
    if os.getenv("SAPPHIRE_API_ENABLED", "true").lower() == "true":
        url = getattr(api_client(), "base_url", None)
        if not isinstance(url, str):
            raise ValueError("Explicit Recap weather needs the meteo client's actual API URL")
        return api_weather_backend(url)
    return csv_weather_backend(intermediate_dir, control_dir)


def valid_weather_backend(value: object) -> bool:
    return isinstance(value, str) and _BACKEND_TOKEN.fullmatch(value) is not None


def _utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.utcoffset() != timedelta(0):
        raise ValueError("Weather timestamps must be timezone-aware UTC datetimes")
    return value.astimezone(UTC)


@dataclass(frozen=True)
class WeatherGeneration:
    """Identity and verified date/stream coverage of a single Recap publication."""

    issue_date: date
    cycle: datetime
    first_day: date
    last_day: date
    streams: frozenset[str]
    generation: str
    published_at: datetime | None = None

    def __post_init__(self) -> None:
        if any(type(day) is not date for day in (self.issue_date, self.first_day, self.last_day)):
            raise ValueError("Issue and coverage boundaries must be dates")
        if not self.first_day <= self.issue_date <= self.last_day:
            raise ValueError("Weather coverage must include its issue date")
        if not isinstance(self.streams, frozenset) or not (
            {"weather"} <= self.streams <= _ALLOWED_STREAMS
        ):
            raise ValueError("Weather streams must include weather and may add ensemble or snow")
        if not isinstance(self.generation, str) or not _GENERATION_TOKEN.fullmatch(self.generation):
            raise ValueError("Generation must be a short opaque ASCII token")

        cycle = _utc(self.cycle)
        nominal_cycle = datetime.combine(self.issue_date, time.min, tzinfo=UTC)
        if nominal_cycle - cycle not in _CYCLE_LOOKBACKS:
            raise ValueError("Cycle must be issue-day 00 UTC or previous-day 00 or 12 UTC")
        object.__setattr__(self, "cycle", cycle)
        if self.published_at is not None:
            object.__setattr__(self, "published_at", _utc(self.published_at))

    def matches_backend(self, backend: str) -> bool:
        return valid_weather_backend(backend) and self.generation.startswith(f"{backend}.")

    def covers(self, issue_date: date, first_day: date, last_day: date, streams: Set[str]) -> bool:
        """Return whether this generation covers the complete requested window."""
        if any(type(day) is not date for day in (issue_date, first_day, last_day)):
            return False
        return (
            self.issue_date == issue_date
            and self.first_day <= first_day <= last_day <= self.last_day
            and streams <= self.streams
        )


def _unique_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Duplicate fields in weather record")
    return fields


def _fsync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


@contextmanager
def coordinated_weather_write() -> Iterator[None]:
    """Fence a managed ordinary writer after the deployment environment has loaded."""
    enabled = os.getenv("SAPPHIRE_RECAP_COORDINATED_WEATHER", "").strip().lower() == "true"
    if not enabled or not uses_recap_weather(
        os.getenv("SAPPHIRE_DG_PROVIDER"), os.getenv("ieasyhydroforecast_organization")
    ):
        yield
        return

    intermediate = os.getenv("ieasyforecast_intermediate_data_path")
    if not intermediate:
        raise ValueError("Coordinated Recap weather writes need an intermediate data directory")
    with RecapWeatherState(intermediate).writer() as lease:
        lease.invalidate()
        yield


class RecapWeatherState:
    """A local readiness record and advisory lock shared by Recap readers and writers."""

    def __init__(self, intermediate_dir: str | os.PathLike[str]) -> None:
        directory = Path(intermediate_dir) / "recap_weather"
        self._record_path = directory / "active.json"
        self._lock_path = directory / "active.lock"

    def _read(self) -> tuple[_RecordStatus, WeatherGeneration] | None:
        try:
            with self._record_path.open("rb") as stream:
                payload = stream.read(_MAX_RECORD_BYTES + 1)
        except FileNotFoundError:
            return None
        if len(payload) > _MAX_RECORD_BYTES:
            return None

        try:
            record = json.loads(payload, object_pairs_hook=_unique_fields)
            if (
                not isinstance(record, dict)
                or record.keys() != _RECORD_FIELDS
                or type(record["version"]) is not int
                or record["version"] != _VERSION
                or record["provider"] != "recap"
                or record["status"] not in ("PENDING", "READY", "INVALIDATED")
            ):
                return None
            status = record["status"]
            published_at = record["published_at"]
            streams = record["streams"]
            if (
                (status == "READY") != (published_at is not None)
                or not isinstance(streams, list)
                or len(streams) > len(_ALLOWED_STREAMS)
                or len(streams) != len(set(streams))
            ):
                return None

            generation = WeatherGeneration(
                issue_date=date.fromisoformat(record["issue_date"]),
                cycle=datetime.fromisoformat(record["cycle"]),
                first_day=date.fromisoformat(record["first_day"]),
                last_day=date.fromisoformat(record["last_day"]),
                streams=frozenset(streams),
                generation=record["generation"],
                published_at=datetime.fromisoformat(published_at)
                if published_at is not None
                else None,
            )
        except (TypeError, ValueError, RecursionError):
            return None
        return status, generation

    def _write(self, status: _RecordStatus, generation: WeatherGeneration) -> None:
        record = {
            "version": _VERSION,
            "provider": "recap",
            "status": status,
            "issue_date": generation.issue_date.isoformat(),
            "cycle": generation.cycle.isoformat(),
            "first_day": generation.first_day.isoformat(),
            "last_day": generation.last_day.isoformat(),
            "streams": sorted(generation.streams),
            "generation": generation.generation,
            "published_at": (
                generation.published_at.isoformat() if generation.published_at is not None else None
            ),
        }
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=self._record_path.parent, delete=False
            ) as stream:
                temporary = Path(stream.name)
                json.dump(record, stream)
                stream.write("\n")
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, self._record_path)
            temporary = None
            if status != "READY":
                # The caller can write external sinks only after invalidation is durable.
                # After a host crash, a lost READY rename leaves durable PENDING.
                directory = self._record_path.parent
                _fsync_directory(directory)
                _fsync_directory(directory.parent)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def ready(self) -> WeatherGeneration | None:
        """Inspect readiness. Use reader() before consuming the actual inputs."""
        record = self._read()
        if record is None or record[0] != "READY":
            return None
        return record[1]

    @contextmanager
    def _lock(self, *, shared: bool) -> Iterator[None]:
        try:
            import fcntl
        except ImportError as exc:
            raise NotImplementedError("Recap weather locking requires POSIX flock") from exc

        self._lock_path.parent.mkdir(parents=True, exist_ok=True)
        with self._lock_path.open("a+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_SH if shared else fcntl.LOCK_EX)
            yield

    @contextmanager
    def writer(self) -> Iterator[_WeatherWriter]:
        """Hold the exclusive lock while beginning, mutating, and verifying publication."""
        with self._lock(shared=False):
            writer = _WeatherWriter(self)
            try:
                yield writer
            finally:
                writer._active = False

    @contextmanager
    def reader(
        self, issue_date: date, first_day: date, last_day: date, streams: Set[str]
    ) -> Iterator[WeatherGeneration]:
        """Hold a shared lock from readiness check through the caller's input reads."""
        with self._lock(shared=True):
            generation = self.ready()
            if generation is None or not generation.covers(
                issue_date, first_day, last_day, streams
            ):
                raise WeatherNotReady(f"Recap weather does not cover the request for {issue_date}")
            yield generation


class _WeatherWriter:
    def __init__(self, state: RecapWeatherState) -> None:
        self._state = state
        self._active = True

    def _require_lock(self) -> None:
        if not self._active:
            raise RuntimeError("Weather writer used outside its lock context")

    def invalidate(self) -> None:
        """Withdraw readiness before an ordinary writer mutates shared forcing."""
        self._require_lock()
        current = self._state._read()
        if current is not None and current[0] != "INVALIDATED":
            self._state._write("INVALIDATED", replace(current[1], published_at=None))

    def begin(self, generation: WeatherGeneration) -> None:
        """Persist PENDING before mutating any published forcing."""
        self._require_lock()
        if generation.published_at is not None:
            raise ValueError("A pending generation cannot have a publication time")
        current = self._state._read()
        if current is not None:
            status, previous = current
            if (generation.issue_date, generation.cycle) < (previous.issue_date, previous.cycle):
                raise StaleWeatherGeneration("Cannot replace a newer Recap issue or cycle")
            if generation.generation == previous.generation and (
                status != "PENDING" or generation != previous
            ):
                raise ValueError("Cannot reuse a weather generation token for a different record")
        self._state._write("PENDING", generation)

    def publish(self, generation: WeatherGeneration) -> None:
        """Promote the matching PENDING record after the caller verifies the final sinks."""
        self._require_lock()
        pending = replace(generation, published_at=None)
        if self._state._read() != ("PENDING", pending):
            raise ValueError("Weather publication does not match the pending generation")
        published_at = generation.published_at or datetime.now(UTC)
        self._state._write("READY", replace(generation, published_at=published_at))


def _validate_reader_issue(issue: date, forecast_issue: date) -> None:
    if type(issue) is not date or type(forecast_issue) is not date or issue != forecast_issue:
        raise ValueError("Recap weather request does not match the forecast issue date")
    if not uses_recap_weather(
        os.getenv("SAPPHIRE_DG_PROVIDER"), os.getenv("ieasyhydroforecast_organization")
    ):
        raise ValueError("Recap weather input fencing requires the Recap provider")


@dataclass(frozen=True)
class WeatherReadRequest:
    """Weather-only input bounds captured for one explicitly dated forecast."""

    issue_date: date
    first_day: date
    last_day: date
    station_codes: tuple[int | str, ...] | None = None

    def __post_init__(self) -> None:
        if any(type(day) is not date for day in (self.issue_date, self.first_day, self.last_day)):
            raise ValueError("Recap weather request boundaries must be dates")
        if not self.first_day <= self.issue_date <= self.last_day:
            raise ValueError("Recap weather request must include its issue date")

    @contextmanager
    def reader(self, forecast_issue: date, *, backend: str) -> Iterator[WeatherGeneration]:
        _validate_reader_issue(self.issue_date, forecast_issue)
        intermediate = os.getenv("ieasyforecast_intermediate_data_path")
        if not intermediate:
            raise ValueError("Recap weather input fencing requires the intermediate data path")
        if not valid_weather_backend(backend):
            raise ValueError("Explicit Recap weather reads require an actual backend identity")
        with RecapWeatherState(intermediate).reader(
            self.issue_date, self.first_day, self.last_day, frozenset({"weather"})
        ) as generation:
            if not generation.matches_backend(backend):
                raise WeatherNotReady("Recap weather is not verified for the requested backend")
            yield generation

    def verify_snapshot(self, frame, *, last_day: date | None = None) -> None:
        """Require paired finite values for the dates actually used by the reader."""
        import numpy as np
        import pandas as pd

        end = self.last_day if last_day is None else last_day
        if type(end) is not date or not self.last_day <= end <= self.last_day + timedelta(days=1):
            raise ValueError("Invalid Recap weather snapshot end date")
        if not self.station_codes:
            raise ValueError("Explicit Recap inputs require the forecast station scope")
        dates = pd.date_range(self.first_day, end)
        recent = frame.loc[frame["date"].isin(dates), ["code", "date", "P", "T"]].copy()
        recent["code"] = recent["code"].astype(int)
        codes = {int(code) for code in self.station_codes}
        recent = recent.loc[recent["code"].isin(codes)]
        if (
            len(recent) != len(codes) * len(dates)
            or recent.duplicated(["code", "date"]).any()
            or not np.isfinite(recent[["P", "T"]].to_numpy(dtype=float, na_value=np.nan)).all()
        ):
            raise ValueError(
                "Loaded Recap weather does not match the required paired input coverage"
            )


def requested_weather_issue(value: str | None, forecast_issue: date | None = None) -> date | None:
    """Parse the explicitly dated weather input contract of an opted-in child."""
    if value is None:
        return None
    try:
        issue = date.fromisoformat(value)
    except (TypeError, ValueError):
        raise ValueError("Recap weather request requires an ISO issue date") from None
    if value != issue.isoformat():
        raise ValueError("Recap weather request requires an ISO issue date")
    _validate_reader_issue(issue, forecast_issue if forecast_issue is not None else issue)
    return issue
