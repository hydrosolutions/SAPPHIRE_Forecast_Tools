from datetime import UTC, date, datetime
from types import SimpleNamespace

import backfill_new_stations as backfill
import extend_era5_reanalysis as era5
import get_era5_reanalysis_data as reanalysis
import pytest
import Quantile_Mapping_OP as qm
from recap_weather_state import RecapWeatherState, WeatherGeneration

ISSUE = date(2026, 12, 20)


@pytest.fixture
def active(tmp_path, monkeypatch):
    monkeypatch.setenv("ieasyforecast_intermediate_data_path", str(tmp_path))
    monkeypatch.setenv("ieasyhydroforecast_API_KEY_GATEAWAY", "synthetic")
    monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", "recap")
    monkeypatch.setattr(backfill, "SAPPHIRE_API_AVAILABLE", True)
    monkeypatch.setattr(
        backfill,
        "SapphirePreprocessingClient",
        lambda **_: SimpleNamespace(readiness_check=lambda: True),
    )
    state = RecapWeatherState(tmp_path)
    generation = WeatherGeneration(
        ISSUE, datetime(2026, 12, 20, tzinfo=UTC), ISSUE, ISSUE, frozenset({"weather"}), "test"
    )
    with state.writer() as writer:
        writer.begin(generation)
        writer.publish(generation)
    return state


@pytest.mark.parametrize(
    ("module", "stage"),
    [
        (qm, "_run_quantile_mapping"),
        (era5, "_extend"),
        (reanalysis, "_download_reanalysis"),
        (backfill, "_backfill"),
    ],
)
@pytest.mark.parametrize(
    ("flag", "provider"), [("true", "recap"), ("false", "recap"), ("true", "legacy")]
)
def test_writer_gate_runs_after_env_load_before_managed_stage(
    active, monkeypatch, module, stage, flag, provider
):
    monkeypatch.delenv("SAPPHIRE_RECAP_COORDINATED_WEATHER", raising=False)
    lock = pytest.importorskip("fcntl")
    intermediate = active._lock_path.parent.parent

    def load_env():
        monkeypatch.setenv("SAPPHIRE_RECAP_COORDINATED_WEATHER", flag)
        monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", provider)

    def stage_called(*args):
        coordinated = flag == "true" and provider == "recap"
        assert (active.ready() is None) is coordinated
        with active._lock_path.open("a+b") as other:
            if coordinated:
                with pytest.raises(BlockingIOError):
                    lock.flock(other, lock.LOCK_EX | lock.LOCK_NB)
            else:
                lock.flock(other, lock.LOCK_EX | lock.LOCK_NB)
        raise RuntimeError("synthetic stage failure")

    monkeypatch.setattr(module.sl, "load_environment", load_env)
    monkeypatch.setattr(module, stage, stage_called)
    with pytest.raises(RuntimeError, match="synthetic stage"):
        module.main()
    assert (RecapWeatherState(intermediate).ready() is None) is (
        flag == "true" and provider == "recap"
    )


def test_explicit_era5_callback_does_not_reacquire_the_publishers_lease(active, monkeypatch):
    monkeypatch.setenv("SAPPHIRE_RECAP_COORDINATED_WEATHER", "true")
    monkeypatch.setattr(era5.sl, "load_environment", lambda: None)

    def unexpected_lock():
        pytest.fail("explicit ERA5 tried to re-acquire the publisher lease")

    def stage(*args):
        assert args == (ISSUE, None, None)

    monkeypatch.setattr(era5, "coordinated_weather_write", unexpected_lock)
    monkeypatch.setattr(era5, "_extend", stage)
    with active.writer():
        era5.main(forecast_date=ISSUE)
    assert active.ready() is not None
