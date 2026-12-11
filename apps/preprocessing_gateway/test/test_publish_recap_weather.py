import json
from datetime import UTC, date, datetime, timedelta

import pandas as pd
import publish_recap_weather as publication
import pytest
from recap_gateway import RecapWeatherSelection, RecapWeatherUnavailable
from recap_weather_state import RecapWeatherState

ISSUE = date(2026, 12, 20)
FIRST_DAY = ISSUE - timedelta(days=1)
DAY_10 = ISSUE + timedelta(days=10)
DAY_11 = ISSUE + timedelta(days=11)
DAY_12 = ISSUE + timedelta(days=12)
CYCLE = datetime(2026, 12, 20, tzinfo=UTC)


class FakeMeteo:
    def __init__(self):
        self.values = {}
        self.writes = []
        self.drop_dashboard_value = False

    def readiness_check(self):
        return True

    def write_meteo(self, records):
        self.writes.append(list(records))
        for record in records:
            key = (record["meteo_type"], record["code"], record["date"])
            value = dict(record)
            if (
                self.drop_dashboard_value
                and key == ("T", "001", ISSUE.isoformat())
                and record["norm"] is not None
            ):
                value["value"] = None
            self.values[key] = value
        return len(records)

    def read_meteo(self, *, meteo_type, start_date, skip, limit):
        found = [
            record
            for (variable, _code, day), record in sorted(self.values.items())
            if variable == meteo_type and day >= start_date
        ]
        return pd.DataFrame(found[skip : skip + limit])


def _weather(code, last_day, *, partial_day=None):
    days = pd.date_range(ISSUE - timedelta(days=1), last_day)
    frame = pd.DataFrame({"date": days, "code": code, "P": 1.23456, "T": 2.34567})
    if partial_day is not None:
        frame.loc[frame["date"].eq(pd.Timestamp(partial_day)), "T"] = float("nan")
    return frame


@pytest.fixture
def scenario(tmp_path, monkeypatch):
    config = tmp_path / "config"
    config.mkdir()
    inventory = {"control": {"hru1": ["001"], "hru2": ["001", "002"]}}
    (config / "weather.json").write_text(json.dumps(inventory))
    intermediate = tmp_path / "intermediate"
    history = intermediate / "hindcast"
    history.mkdir(parents=True)
    for hru in ("hru1", "hru2"):
        for variable in ("P", "T"):
            pd.DataFrame(
                {
                    "date": ["2025-12-20", "2025-12-31", "2025-12-20", "2025-12-31"],
                    "code": ["001", "001", "002", "002"],
                    variable: [6.0, 7.0, 8.0, 9.0],
                }
            ).to_csv(history / f"{hru}_{variable}_reanalysis.csv", index=False)
    settings = {
        "ieasyforecast_configuration_path": str(config),
        "ieasyforecast_intermediate_data_path": str(intermediate),
        "ieasyhydroforecast_models_and_scalers_path": str(intermediate),
        "ieasyhydroforecast_HRU_CONTROL_MEMBER": "hru1, hru2",
        "ieasyhydroforecast_Q_MAP_PARAM_PATH": "unused_params",
        "ieasyhydroforecast_OUTPUT_PATH_CM": "control",
        "ieasyhydroforecast_OUTPUT_PATH_ENS": "ensemble",
        "ieasyhydroforecast_OUTPUT_PATH_REANALYSIS": "hindcast",
        "ieasyhydroforecast_API_KEY_GATEAWAY": "synthetic",
        "SAPPHIRE_DG_PROVIDER": "recap",
        "SAPPHIRE_RECAP_WEATHER_INVENTORY": "weather.json",
        "SAPPHIRE_API_ENABLED": "true",
        "SAPPHIRE_API_URL": publication.DEFAULT_WEATHER_API_URL,
        "SAPPHIRE_SYNC_MODE": "operational",
        "SAPPHIRE_ML_IMPUTE_LAST_WEATHER_DAY": "true",
        "ieasyhydroforecast_run_CM_models": "false",
        "ieasyhydroforecast_ensemble_forcing_required": "false",
        "ieasyhydroforecast_ECMWF_IFS_lead_time": "15",
    }
    for key, value in settings.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(publication.sl, "load_environment", lambda: None)
    client = FakeMeteo()
    monkeypatch.setattr(publication.era5, "SAPPHIRE_API_AVAILABLE", True)
    monkeypatch.setattr(publication.era5, "SapphirePreprocessingClient", lambda **_: client)
    selection = RecapWeatherSelection(
        CYCLE,
        {
            "hru1": _weather("001", DAY_11, partial_day=DAY_11),
            "hru2": pd.concat(
                [_weather("001", DAY_11 - timedelta(days=1)), _weather("002", DAY_11)],
                ignore_index=True,
            ),
        },
        {},
        ISSUE + timedelta(days=10),
    )
    calls, snow_calls = [], []

    class Gateway:
        def __init__(self, key):
            assert key == "synthetic"

        def select_weather(self, *args, **kwargs):
            calls.append((args, kwargs))
            return selection

    monkeypatch.setattr(publication, "RecapGateway", Gateway)
    monkeypatch.setattr(
        publication.snow, "main", lambda *, forecast_date: snow_calls.append(forecast_date)
    )
    return intermediate, config, client, calls, snow_calls


def _run():
    return publication.main(["--issue-date", ISSUE.isoformat()])


def _run_request(*, first_day=FIRST_DAY, last_day=DAY_10, streams="weather", backend=None):
    return publication.main(
        [
            "--issue-date",
            ISSUE.isoformat(),
            "--first-day",
            first_day.isoformat(),
            "--last-day",
            last_day.isoformat(),
            "--streams",
            streams,
            "--backend-identity",
            backend or publication.api_weather_backend(publication.DEFAULT_WEATHER_API_URL),
        ]
    )


def _seed(client, variable, day, value, norm):
    client.values[(variable, "001", day.isoformat())] = {
        "code": "001",
        "date": day.isoformat(),
        "value": value,
        "norm": norm,
    }


def test_publish_verifies_era5_final_union_and_preserves_valid_day_eleven(scenario):
    intermediate, _, client, calls, snow_calls = scenario
    _seed(client, "P", DAY_12, 101.0, 8.5)
    _seed(client, "T", DAY_11, 102.0, 5.5)

    assert _run() == 0
    state = RecapWeatherState(intermediate)
    ready = state.ready()
    assert ready is not None
    assert ready.last_day == ISSUE + timedelta(days=10)
    assert calls[0][1]["required_last_day"] == ready.last_day
    assert ready.streams == frozenset({"weather"})
    assert snow_calls == [ISSUE]
    p_final = client.values[("P", "001", DAY_11.isoformat())]
    assert p_final["value"] == 1.235 and p_final["norm"] == 7.0
    assert client.values[("T", "001", DAY_11.isoformat())]["value"] is None
    assert client.values[("T", "002", DAY_11.isoformat())]["value"] == 2.346
    stale = client.values[("P", "001", DAY_12.isoformat())]
    assert stale["value"] is None and stale["norm"] == 8.5
    assert {code for _, code, _ in client.values} == {"001", "002"}

    data = pd.read_csv(intermediate / "control" / "hru1_T_control_member.csv", dtype={"code": str})
    assert data["code"].eq("001").all()
    assert data.loc[data["date"].eq(DAY_11.isoformat()), "T"].isna().all()

    writes = len(client.writes)
    assert _run() == 0
    assert len(calls) == 1
    assert len(client.writes) == writes
    assert state.ready() == ready
    assert snow_calls == [ISSUE, ISSUE]


@pytest.mark.parametrize("last_day", [DAY_11, DAY_12])
def test_explicit_longer_request_requires_its_own_coverage(scenario, monkeypatch, last_day):
    intermediate, _, client, calls, _ = scenario
    assert _run() == 0
    state = RecapWeatherState(intermediate)
    day_ten_generation = state.ready()
    assert day_ten_generation.last_day == DAY_10
    write_count = len(client.writes)

    def delayed(*args, **kwargs):
        assert kwargs["required_last_day"] == last_day
        raise RecapWeatherUnavailable("synthetic timing")

    monkeypatch.setattr(publication.RecapGateway, "select_weather", delayed)
    assert _run_request(last_day=last_day) == publication.PENDING_EXIT
    assert state.ready() == day_ten_generation
    assert len(client.writes) == write_count

    def available(*args, **kwargs):
        assert kwargs["required_last_day"] == last_day
        calls.append(kwargs)
        control = {
            "hru1": _weather("001", last_day),
            "hru2": pd.concat([_weather("001", last_day), _weather("002", last_day)]),
        }
        return RecapWeatherSelection(CYCLE, control, {}, last_day)

    monkeypatch.setattr(publication.RecapGateway, "select_weather", available)
    assert _run_request(last_day=last_day) == 0
    assert state.ready().last_day == last_day
    assert state.ready().generation != day_ten_generation.generation
    assert client.values["T", "001", last_day.isoformat()]["value"] == 2.346
    assert _run_request(last_day=last_day) == 0
    assert len(calls) == 2


@pytest.mark.parametrize(
    "request_args",
    [
        {"first_day": FIRST_DAY - timedelta(days=1)},
        {"first_day": ISSUE + timedelta(days=1)},
        {"last_day": FIRST_DAY},
        {"last_day": ISSUE + timedelta(days=16)},
        {"streams": "weather,ensemble"},
        {"backend": "api-" + "0" * 24},
    ],
)
def test_unsupported_request_leaves_both_streams_untouched(scenario, request_args):
    intermediate, _, client, calls, snow_calls = scenario
    assert _run_request(**request_args) == 1
    assert calls == []
    assert client.writes == []
    assert snow_calls == []
    assert RecapWeatherState(intermediate).ready() is None


def test_explicit_subset_keeps_complete_operational_window(scenario):
    intermediate, _, _, calls, _ = scenario
    assert _run_request(first_day=ISSUE, last_day=ISSUE) == 0
    assert calls[0][1]["required_last_day"] == DAY_10
    ready = RecapWeatherState(intermediate).ready()
    assert ready.first_day == FIRST_DAY
    assert ready.last_day == DAY_10


def test_explicit_request_cannot_exceed_configured_lookahead(scenario, monkeypatch):
    intermediate, _, client, calls, snow_calls = scenario
    monkeypatch.setenv("ieasyhydroforecast_ECMWF_IFS_lead_time", "11")
    assert _run_request(last_day=DAY_12) == 1
    assert calls == []
    assert client.writes == []
    assert snow_calls == []
    assert RecapWeatherState(intermediate).ready() is None


def test_beyond_lookahead_finite_value_refuses_readiness(scenario):
    intermediate, _, client, _, snow_calls = scenario
    beyond = ISSUE + timedelta(days=16)
    _seed(client, "T", beyond, 105.0, 3.0)
    assert _run() == 1
    assert snow_calls == [ISSUE]
    assert RecapWeatherState(intermediate).ready() is None
    assert client.values[("T", "001", beyond.isoformat())]["value"] == 105.0


def test_extension_clobber_cannot_publish_readiness_and_can_retry(scenario):
    intermediate, _, client, calls, snow_calls = scenario
    client.drop_dashboard_value = True
    assert _run() == 1
    record_path = intermediate / "recap_weather" / "active.json"
    pending = json.loads(record_path.read_text())
    assert pending["status"] == "PENDING"
    assert RecapWeatherState(intermediate).ready() is None
    client.drop_dashboard_value = False
    assert _run() == 0
    assert len(calls) == 2
    assert snow_calls == [ISSUE, ISSUE]
    assert RecapWeatherState(intermediate).ready().generation != pending["generation"]


@pytest.mark.parametrize(
    "snow_result, expected", [(0, 75), (1, 76), (SystemExit(1), 76), (RuntimeError(), 76)]
)
def test_weather_wait_always_runs_snow_without_beginning(
    scenario, monkeypatch, snow_result, expected
):
    intermediate, _, client, _, snow_calls = scenario

    class Gateway:
        def __init__(self, key):
            pass

        def select_weather(self, *args, **kwargs):
            raise RecapWeatherUnavailable("synthetic timing")

    def snow(*, forecast_date):
        snow_calls.append(forecast_date)
        if isinstance(snow_result, BaseException):
            raise snow_result
        return snow_result

    monkeypatch.setattr(publication, "RecapGateway", Gateway)
    monkeypatch.setattr(publication.snow, "main", snow)
    assert _run() == expected
    assert snow_calls == [ISSUE]
    assert client.writes == []
    assert not (intermediate / "recap_weather" / "active.json").exists()


def test_snow_failure_is_hard_when_weather_is_ready(scenario, monkeypatch):
    intermediate, _, _, _, _ = scenario
    monkeypatch.setattr(publication.snow, "main", lambda *, forecast_date: 1)
    assert _run() == 1
    assert RecapWeatherState(intermediate).ready().last_day == DAY_10


def test_invalid_inventory_keeps_weather_untouched_but_runs_snow(scenario):
    intermediate, config, client, calls, snow_calls = scenario
    (config / "weather.json").write_text('{"control":{"hru1":["001"],"hru2":[2]}}')
    assert _run() == 1
    assert calls == []
    assert client.writes == []
    assert snow_calls == [ISSUE]
    assert not (intermediate / "control").exists()


def test_csv_receipt_incompatible_with_subsequent_api_mode(scenario, monkeypatch):
    intermediate, _, client, calls, _ = scenario
    monkeypatch.setenv("SAPPHIRE_API_ENABLED", "false")
    assert _run() == 0
    state = RecapWeatherState(intermediate)
    csv_generation = state.ready().generation
    assert client.writes == []

    monkeypatch.setenv("SAPPHIRE_API_ENABLED", "true")
    assert _run() == 0
    assert len(calls) == 2
    assert client.writes
    assert state.ready().generation != csv_generation


def test_rejects_conflicting_values_across_control_hrus():
    left = _weather("001", DAY_11)
    right = left.copy()
    right.loc[right["date"] == pd.Timestamp(ISSUE), "P"] += 1.0
    with pytest.raises(ValueError, match="conflicting values"):
        publication._intended_api_values({"left": (left, left), "right": (right, left)}, ISSUE)


def test_missing_final_day_value_across_new_year_keeps_existing_norm(scenario, monkeypatch):
    intermediate, _, client, _, _ = scenario
    issue = ISSUE + timedelta(days=1)
    final_day = issue + timedelta(days=11)
    cycle = CYCLE + timedelta(days=1)
    _seed(client, "T", final_day, 102.0, 5.5)

    def shifted(frame):
        return frame.assign(date=frame["date"] + pd.Timedelta(days=1))

    selected = RecapWeatherSelection(
        cycle,
        {
            "hru1": shifted(_weather("001", DAY_11, partial_day=DAY_11)),
            "hru2": shifted(
                pd.concat(
                    [_weather("001", DAY_11 - timedelta(days=1)), _weather("002", DAY_11)],
                    ignore_index=True,
                )
            ),
        },
        {},
        issue + timedelta(days=10),
    )

    class Gateway:
        def __init__(self, key):
            pass

        def select_weather(self, *args, **kwargs):
            return selected

    monkeypatch.setattr(publication, "RecapGateway", Gateway)
    assert publication.main(["--issue-date", issue.isoformat()]) == 0
    assert RecapWeatherState(intermediate).ready().issue_date == issue
    assert client.values["T", "001", final_day.isoformat()]["value"] is None
    assert client.values["T", "001", final_day.isoformat()]["norm"] == 5.5
    assert client.values["P", "001", final_day.isoformat()]["value"] == 1.235


def test_ensemble_gate_requires_full_weather_and_validates_all_members(scenario, monkeypatch):
    intermediate, config, client, _, _ = scenario
    inventory = json.loads((config / "weather.json").read_text())
    inventory["ensemble"] = {"ens": ["shape"]}
    (config / "weather.json").write_text(json.dumps(inventory))
    (config / "aliases.json").write_text('{"gateway_name_twins": {"ens": "local"}}')
    monkeypatch.setenv("ieasyhydroforecast_config_file_data_gateway_name_twins", "aliases.json")
    monkeypatch.setenv("ieasyhydroforecast_ensemble_forcing_required", "true")
    monkeypatch.setenv("ieasyhydroforecast_HRU_ENSEMBLE", "ens")
    control = {
        "hru1": _weather("001", DAY_12),
        "hru2": pd.concat([_weather("001", DAY_12), _weather("002", DAY_12)], ignore_index=True),
    }
    frame = _weather("ens", DAY_11).loc[lambda data: data["date"] > pd.Timestamp(ISSUE)]
    members = pd.concat(
        [frame.assign(name="shape", ensemble_member=member) for member in range(1, 51)],
        ignore_index=True,
    )
    calls = []

    class Gateway:
        def __init__(self, key):
            pass

        def select_weather(self, *args, **kwargs):
            calls.append(kwargs)
            return RecapWeatherSelection(CYCLE, control, {"ens": members}, DAY_12)

    monkeypatch.setattr(publication, "RecapGateway", Gateway)
    assert _run_request(first_day=ISSUE, last_day=ISSUE) == 0
    assert calls[0]["required_last_day"] == DAY_11
    ready = RecapWeatherState(intermediate).ready()
    assert ready.streams == frozenset({"weather", "ensemble"})
    assert ready.last_day == DAY_11
    assert client.values["P", "001", DAY_12.isoformat()]["value"] == 1.235
    result = pd.read_csv(intermediate / "ensemble" / "local_T_ensemble_forecast.csv")
    assert result["code"].eq("local").all()
    assert result.groupby("ensemble_member")["date"].size().to_dict() == dict.fromkeys(
        range(1, 51), 11
    )
    assert _run_request(last_day=DAY_11, streams="weather,ensemble") == 0
    assert len(calls) == 1

    inventory["ensemble"]["ens"].append("other-shape")
    (config / "weather.json").write_text(json.dumps(inventory))
    assert _run() == 1
    assert len(calls) == 1


def test_quantile_mapping_preserves_unpaired_final_day_value(tmp_path):
    frame = _weather("001", DAY_11, partial_day=DAY_11)
    for variable in ("P", "T"):
        pd.DataFrame({"code": ["001"], "a": [1.0], "b": [0.0], "wet_day": [0.0]}).to_csv(
            tmp_path / f"HRUhru_{variable}_params.csv", index=False
        )
    mapped_p, mapped_t = publication.qm.map_staged_recap_weather(frame, tmp_path, "hru")
    assert mapped_p.iloc[-1]["P"] == 1.0
    assert pd.isna(mapped_t.iloc[-1]["T"])
