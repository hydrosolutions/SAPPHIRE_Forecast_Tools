"""Synthetic tests for the deployment-local forecast mutation lease."""

import subprocess
import sys
from datetime import date

import pytest
from forecast_write_lease import (
    ForecastWriteBusy,
    forecast_write_lease,
    maintenance_excluded_issue_dates,
)

_MAINTENANCE_EXCLUSIONS = "SAPPHIRE_RECAP_MAINTENANCE_EXCLUDED_ISSUES"


def test_maintenance_exclusions_are_exact_dates(monkeypatch):
    monkeypatch.delenv(_MAINTENANCE_EXCLUSIONS, raising=False)
    assert maintenance_excluded_issue_dates() == frozenset()
    monkeypatch.setenv(_MAINTENANCE_EXCLUSIONS, "")
    assert maintenance_excluded_issue_dates() == frozenset()

    monkeypatch.setenv(_MAINTENANCE_EXCLUSIONS, "2026-12-10,2026-12-11")
    assert maintenance_excluded_issue_dates() == frozenset({date(2026, 12, 10), date(2026, 12, 11)})


@pytest.mark.parametrize(
    "value", ["20261210", "2026-W50-4", "2026-02-30", "2026-12-10,", " 2026-12-10"]
)
def test_invalid_maintenance_exclusions_raise_before_use(monkeypatch, value):
    monkeypatch.setenv(_MAINTENANCE_EXCLUSIONS, value)
    with pytest.raises(ValueError, match=_MAINTENANCE_EXCLUSIONS):
        maintenance_excluded_issue_dates()


@pytest.mark.parametrize("provider,enabled", [("legacy", "true"), ("recap", "false")])
def test_ordinary_lease_is_inactive_off_opted_in_recap(tmp_path, monkeypatch, provider, enabled):
    monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", provider)
    monkeypatch.setenv("SAPPHIRE_RECAP_COORDINATED_WEATHER", enabled)
    monkeypatch.setenv("ieasyforecast_intermediate_data_path", str(tmp_path))
    with forecast_write_lease():
        assert not list(tmp_path.iterdir())


def test_opted_in_ordinary_writer_and_required_recovery_share_the_same_inode(tmp_path, monkeypatch):
    monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", "recap")
    monkeypatch.setenv("SAPPHIRE_RECAP_COORDINATED_WEATHER", "true")
    monkeypatch.setenv("ieasyforecast_intermediate_data_path", str(tmp_path))

    with forecast_write_lease():
        (path,) = tmp_path.iterdir()
        inode = path.stat().st_ino
        with pytest.raises(ForecastWriteBusy):
            with forecast_write_lease(required=True, wait=False):
                pytest.fail("The second writer must wait")

        # A separate process resolves the same inode and cannot acquire the lease.
        probe = subprocess.run(
            [
                sys.executable,
                "-c",
                "import fcntl, sys\n"
                "with open(sys.argv[1], 'a') as lock:\n"
                "    try:\n"
                "        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
                "    except BlockingIOError:\n"
                "        sys.exit(0)\n"
                "    sys.exit(1)\n",
                str(path),
            ],
            timeout=10,
            check=False,
        )
        assert probe.returncode == 0

    with forecast_write_lease(required=True, wait=False):
        assert path.stat().st_ino == inode


def test_lock_releases_after_writer_exception(tmp_path, monkeypatch):
    monkeypatch.setenv("ieasyforecast_intermediate_data_path", str(tmp_path))
    with pytest.raises(RuntimeError, match="synthetic mutation error"):
        with forecast_write_lease(required=True):
            raise RuntimeError("synthetic mutation error")
    with forecast_write_lease(required=True, wait=False):
        pass


def test_required_lease_needs_an_existing_intermediate_directory(tmp_path, monkeypatch):
    monkeypatch.setenv("ieasyforecast_intermediate_data_path", str(tmp_path / "unmounted"))
    with pytest.raises(ValueError, match="intermediate data directory"):
        with forecast_write_lease(required=True):
            pytest.fail("Mutation cannot proceed in a separate filesystem")
