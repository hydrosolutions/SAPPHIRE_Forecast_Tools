"""Local serialization of participating forecast mutations on a shared deployment volume."""

import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date
from pathlib import Path

from recap_weather_state import uses_recap_weather

_LOCK_FILENAME = ".sapphire-forecast-write.lock"


class ForecastWriteBusy(RuntimeError):
    """Another participating forecast writer holds the local deployment lease."""


def maintenance_excluded_issue_dates() -> frozenset[date]:
    """Read the exact issue dates protected by the scheduled maintenance caller."""
    name = "SAPPHIRE_RECAP_MAINTENANCE_EXCLUDED_ISSUES"
    raw = os.getenv(name, "")
    if not raw:
        return frozenset()

    days = set()
    for value in raw.split(","):
        try:
            day = date.fromisoformat(value)
            if day.isoformat() != value:
                raise ValueError
        except ValueError:
            raise ValueError(f"{name} requires comma-separated YYYY-MM-DD dates") from None
        days.add(day)
    return frozenset(days)


@contextmanager
def forecast_write_lease(*, required: bool = False, wait: bool = True) -> Iterator[None]:
    """Exclusively lock forecast writes on one shared intermediate data directory.

    Recovery entry points can require the lease explicitly. Ordinary call sites
    share it on opted-in Recap deployments after loading their environment.
    The outer mutation owner holds the lease through final eligibility reads,
    writes, and any read-back. Nested or uncooperative writers cannot use this
    as API compare-and-swap. The persistent lock inode must never be unlinked.
    """
    if not required:
        enabled = os.getenv("SAPPHIRE_RECAP_COORDINATED_WEATHER", "").strip().lower() == "true"
        if not enabled or not uses_recap_weather(
            os.getenv("SAPPHIRE_DG_PROVIDER"), os.getenv("ieasyhydroforecast_organization")
        ):
            yield
            return

    intermediate = os.getenv("ieasyforecast_intermediate_data_path")
    if not intermediate or not Path(intermediate).is_dir():
        raise ValueError("Forecast write lease requires the configured intermediate data directory")

    # Keep ordinary and legacy imports portable. A coordinated deployment needs flock.
    import fcntl

    with (Path(intermediate) / _LOCK_FILENAME).open("a") as stream:
        operation = fcntl.LOCK_EX if wait else fcntl.LOCK_EX | fcntl.LOCK_NB
        try:
            fcntl.flock(stream, operation)
        except BlockingIOError as error:
            raise ForecastWriteBusy("Another forecast writer holds the deployment lease") from error
        try:
            yield
        finally:
            fcntl.flock(stream, fcntl.LOCK_UN)
