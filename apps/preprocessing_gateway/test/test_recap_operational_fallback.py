"""Run the existing weather entry point with local CSVs and fake APIs."""

from datetime import UTC, date, datetime, time, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest
import Quantile_Mapping_OP as qm
import recap_gateway
from recap_client import ApiDataUnavailableError

ISSUE = date(2026, 12, 9)
PREVIOUS = ISSUE - timedelta(days=1)
STATIONS = {"control_a": "00001", "control_b": "00002"}
PRIOR_CODES = {"P": "00003", "T": "00004"}


class FakeRecap:
    def __init__(self):
        self.calls = []
        self.older_last_day = 10
        self.missing_nominal_hrus = {"control_b"}
        self.older_first_hru_codes = {12: (STATIONS["control_a"],)}

    def operational(
        self, *, hru_code, forecast_run_date, forecast_run_hour, ifs_variable_name, **_
    ):
        self.calls.append((forecast_run_date, forecast_run_hour, hru_code, ifs_variable_name))
        nominal = forecast_run_date == ISSUE
        available = (nominal and hru_code not in self.missing_nominal_hrus) or (
            forecast_run_date == PREVIOUS
            and forecast_run_hour in self.older_first_hru_codes
            and self.older_last_day
        )
        if not available:
            raise ApiDataUnavailableError(
                "missing", url="https://recap.invalid", params={}, status_code=400, body={}
            )
        last_day = ISSUE + timedelta(days=12 if nominal else self.older_last_day)
        dates = pd.date_range(PREVIOUS, last_day + timedelta(days=1), freq="6h", tz="UTC")[:-1]
        cycle = pd.Timestamp(datetime.combine(forecast_run_date, time(forecast_run_hour), UTC))
        codes = (
            self.older_first_hru_codes[forecast_run_hour]
            if not nominal and hru_code == "control_a"
            else (STATIONS[hru_code],)
        )
        if nominal:
            precipitation, temperature = 0.003, 284.15
        elif forecast_run_hour == 12:
            precipitation, temperature = 0.001, 278.15
        else:
            precipitation, temperature = 0.002, 279.15
        value = precipitation if ifs_variable_name == "tp" else temperature
        return pd.DataFrame(
            {
                **dict.fromkeys(codes, value),
                "source": ["ifs" if day >= cycle else "era5_land" for day in dates],
                "source_run": [cycle if day >= cycle else pd.NaT for day in dates],
            },
            index=dates,
        )


class FakeMeteo:
    def __init__(self):
        self.batches = []

    def readiness_check(self):
        return True

    def read_meteo(self, *, start_date, end_date, **_):
        stale = (ISSUE + timedelta(days=11)).isoformat()
        return pd.DataFrame(
            [
                {"code": code, "date": stale, "value": 19.0, "norm": 7.0}
                for code in STATIONS.values()
                if start_date <= stale <= end_date
            ]
        )

    def write_meteo(self, records):
        self.batches.append(records)
        return len(records)


@pytest.fixture
def gateway(tmp_path, monkeypatch):
    for key, value in {
        "ieasyforecast_intermediate_data_path": str(tmp_path),
        "ieasyhydroforecast_models_and_scalers_path": str(tmp_path),
        "ieasyforecast_configuration_path": str(tmp_path),
        "ieasyhydroforecast_Q_MAP_PARAM_PATH": "qmap_params",
        "ieasyhydroforecast_config_file_data_gateway_name_twins": "twins.json",
        "ieasyhydroforecast_OUTPUT_PATH_CM": "control",
        "ieasyhydroforecast_OUTPUT_PATH_DG": "download",
        "ieasyhydroforecast_OUTPUT_PATH_ENS": "ensemble",
        "ieasyhydroforecast_HRU_CONTROL_MEMBER": ",".join(STATIONS),
        "ieasyhydroforecast_organization": "kghm",
        "ieasyhydroforecast_API_KEY_GATEAWAY": "synthetic-test-key",
        "ieasyhydroforecast_available_ML_models": "TFT,TIDE",
        "ieasyhydroforecast_run_CM_models": "false",
        "ieasyhydroforecast_ensemble_forcing_required": "false",
        "ieasyhydroforecast_ECMWF_IFS_lead_time": "15",
        "SAPPHIRE_CONSISTENCY_CHECK": "false",
        "SAPPHIRE_API_ENABLED": "true",
        "SAPPHIRE_API_URL": "http://meteo.invalid",
        "SAPPHIRE_RECAP_DG_URL": "https://recap.invalid",
    }.items():
        monkeypatch.setenv(key, value)
    for key in (
        "SAPPHIRE_SYNC_MODE",
        "SAPPHIRE_DG_PROVIDER",
        "SAPPHIRE_ML_IMPUTE_LAST_WEATHER_DAY",
    ):
        monkeypatch.delenv(key, raising=False)
    recap, meteo = FakeRecap(), FakeMeteo()
    monkeypatch.setattr(qm.sl, "load_environment", lambda: None)
    monkeypatch.setattr(recap_gateway, "RecapClient", lambda _: SimpleNamespace(ecmwf=recap))
    monkeypatch.setattr(qm, "SAPPHIRE_API_AVAILABLE", True)
    monkeypatch.setattr(qm, "SapphirePreprocessingClient", lambda **_: meteo)
    return tmp_path, recap, meteo


def _run():
    with pytest.raises(SystemExit) as exit_info:
        qm.main(forecast_date=ISSUE)
    return exit_info.value.code


def _write_prior_control(root, variables):
    directory = root / "control"
    directory.mkdir()
    for variable in variables:
        (directory / f"control_a_{variable}_control_member.csv").write_text(
            f"date,{variable},code\n"
            f"{PREVIOUS},1.0,{STATIONS['control_a']}\n"
            f"{PREVIOUS},2.0,{PRIOR_CODES[variable]}\n"
        )
    return directory


def test_operational_gateway_publishes_one_older_cycle_and_clears_stale_tail(gateway):
    root, recap, meteo = gateway

    assert _run() == 0

    assert {(day, hour) for day, hour, _, _ in recap.calls} == {(ISSUE, 0), (PREVIOUS, 12)}
    assert len(meteo.batches) == 4
    for hru, code in STATIONS.items():
        for variable, value in (("P", 4.0), ("T", 5.0)):
            filename = root / "control" / f"{hru}_{variable}_control_member.csv"
            frame = pd.read_csv(filename, dtype={"code": str})
            assert frame["code"].unique().tolist() == [code]
            assert frame[variable].eq(value).all()
            assert (
                frame.date.tolist()
                == pd.date_range(PREVIOUS, ISSUE + timedelta(days=10)).strftime("%Y-%m-%d").tolist()
            )
            records = [
                record
                for batch in meteo.batches
                for record in batch
                if record["code"] == code and record["meteo_type"] == variable
            ]
            assert [record["value"] for record in records[:-1]] == [value] * 12
            assert records[-1]["date"] == (ISSUE + timedelta(days=11)).isoformat()
            assert records[-1]["value"] is None
            assert records[-1]["norm"] == 7.0
    assert not (root / "ensemble").exists()


@pytest.mark.parametrize(
    ("published_variables", "missing_at_noon"), [("PT", "P"), ("PT", "T"), ("P", "P"), ("T", "T")]
)
def test_prior_control_station_coverage_selects_the_complete_older_cycle(
    gateway, published_variables, missing_at_noon
):
    root, recap, meteo = gateway
    output = _write_prior_control(root, published_variables)
    recap.missing_nominal_hrus.add("control_a")
    all_codes = (STATIONS["control_a"], *PRIOR_CODES.values())
    recap.older_first_hru_codes = {
        12: tuple(code for code in all_codes if code != PRIOR_CODES[missing_at_noon]),
        0: all_codes,
    }

    assert _run() == 0

    assert recap.calls[:3] == [
        (ISSUE, 0, "control_a", "tp"),
        (PREVIOUS, 12, "control_a", "tp"),
        (PREVIOUS, 12, "control_a", "2t"),
    ]
    assert len(meteo.batches) == 4
    for variable, value in (("P", 8.0), ("T", 6.0)):
        frame = pd.read_csv(
            output / f"control_a_{variable}_control_member.csv", dtype={"code": str}
        )
        assert set(frame["code"]) == set(all_codes)
        assert frame[variable].eq(value).all()
        written = [
            row
            for batch in meteo.batches
            for row in batch
            if row["meteo_type"] == variable and row["value"] is not None
        ]
        assert {row["code"] for row in written} == {*all_codes, STATIONS["control_b"]}
        assert {row["value"] for row in written} == {value}


def test_older_cycles_missing_previously_published_stations_leave_outputs_untouched(gateway):
    root, recap, meteo = gateway
    output = _write_prior_control(root, "PT")
    existing = {path: path.read_bytes() for path in output.iterdir()}
    recap.missing_nominal_hrus.add("control_a")
    recap.older_first_hru_codes[0] = recap.older_first_hru_codes[12]

    assert _run() == 1

    assert recap.calls == [
        (ISSUE, 0, "control_a", "tp"),
        (PREVIOUS, 12, "control_a", "tp"),
        (PREVIOUS, 12, "control_a", "2t"),
        (PREVIOUS, 0, "control_a", "tp"),
        (PREVIOUS, 0, "control_a", "2t"),
    ]
    assert {path: path.read_bytes() for path in output.iterdir()} == existing
    assert not meteo.batches


@pytest.mark.parametrize(
    "malformed_csv",
    [
        "invalid column\nprivate-data\n",
        "date,P,code\n",
        "date,P,code\n2026-12-08,1,private-data,extra\n",
        "date,P,code\n2026-12-08,1,\n",
        'date,P,code\n2026-12-08,1,"private-data\n',
    ],
)
def test_fallback_rejects_malformed_prior_control_without_disclosing_contents(
    gateway, caplog, malformed_csv
):
    root, recap, meteo = gateway
    output = _write_prior_control(root, "T")
    invalid = output / "control_a_P_control_member.csv"
    invalid.write_text(malformed_csv)
    existing = {path: path.read_bytes() for path in output.iterdir()}
    recap.missing_nominal_hrus.add("control_a")

    assert _run() == 1

    assert recap.calls == [(ISSUE, 0, "control_a", "tp")]
    assert {path: path.read_bytes() for path in output.iterdir()} == existing
    assert not meteo.batches
    assert "Unable to verify previously published control CSVs" in caplog.text
    assert "private-data" not in caplog.text


@pytest.mark.parametrize("ensembles_required", [False, True])
def test_usable_issue_day_weather_retains_its_full_tail(gateway, monkeypatch, ensembles_required):
    root, recap, meteo = gateway
    recap.missing_nominal_hrus.clear()
    (root / "control").mkdir()
    (root / "control" / "control_a_P_control_member.csv").write_text("malformed previous weather\n")
    ensemble = Mock(
        return_value=pd.DataFrame(
            {
                "date": [pd.Timestamp(ISSUE)],
                "code": ["ensemble_a"],
                "ensemble_member": [1],
                "P": [1.0],
                "T": [2.0],
            }
        )
    )
    monkeypatch.setattr(qm.RecapGateway, "ensemble_weather", ensemble)
    if ensembles_required:
        monkeypatch.setenv("ieasyhydroforecast_ensemble_forcing_required", "true")
        monkeypatch.setenv("ieasyhydroforecast_HRU_ENSEMBLE", "ensemble_a")

    assert _run() == 0

    assert {(day, hour) for day, hour, _, _ in recap.calls} == {(ISSUE, 0)}
    assert (root / "ensemble").exists() is ensembles_required
    if ensembles_required:
        ensemble.assert_called_once_with("ensemble_a", ISSUE, ISSUE + timedelta(days=12))
    else:
        ensemble.assert_not_called()
    assert all(
        record["value"] == 12.0
        for batch in meteo.batches
        for record in batch
        if record["meteo_type"] == "P"
    )
    assert {batch[-1]["date"] for batch in meteo.batches} == {
        (ISSUE + timedelta(days=12)).isoformat()
    }


@pytest.mark.parametrize(
    ("setting", "value"),
    [
        ("SAPPHIRE_ML_IMPUTE_LAST_WEATHER_DAY", "false"),
        ("ieasyhydroforecast_available_ML_models", "TFT,ARIMA"),
    ],
)
def test_strict_operational_models_leave_existing_outputs_when_cycles_are_exhausted(
    gateway, monkeypatch, setting, value
):
    root, recap, meteo = gateway
    monkeypatch.setenv(setting, value)
    output = root / "control"
    output.mkdir()
    existing = output / "control_a_P_control_member.csv"
    prior = f"date,P,code\n{PREVIOUS},1.0,{STATIONS['control_a']}\n"
    existing.write_text(prior)

    assert _run() == 1

    assert {(day, hour) for day, hour, _, _ in recap.calls} == {
        (ISSUE, 0),
        (PREVIOUS, 12),
        (PREVIOUS, 0),
    }
    assert list(output.iterdir()) == [existing]
    assert existing.read_text() == prior
    assert not meteo.batches


@pytest.mark.parametrize(
    ("gap_day", "only_later_precipitation", "message"),
    [
        (10, False, "Mapped forcing is incomplete through"),
        (11, False, "Mapped forcing has an interior gap on day 11"),
        (11, True, "Mapped forcing has an interior gap on day 11"),
    ],
)
def test_unusable_mapped_weather_in_later_hru_blocks_all_writes(
    gateway, monkeypatch, caplog, gap_day, only_later_precipitation, message
):
    root, recap, meteo = gateway
    recap.older_last_day = 12
    params = root / "qmap_params"
    params.mkdir()
    for hru, code in STATIONS.items():
        for variable in ("P", "T"):
            (params / f"HRU{hru}_{variable}_params.csv").write_text(
                f"code,a,b,wet_day\n{code},1,1,0\nsynthetic-unused,1,1,0\n"
            )
    real_mapping = qm.dg_utils.do_quantile_mapping

    def introduce_gap(raw, p_params, t_params, ensemble):
        p, t = real_mapping(raw, p_params, t_params, ensemble)
        if STATIONS["control_b"] in t["code"].values:
            t.loc[t.date.eq(pd.Timestamp(ISSUE + timedelta(days=gap_day))), "T"] = float("nan")
            if only_later_precipitation:
                t.loc[t.date.eq(pd.Timestamp(ISSUE + timedelta(days=12))), "T"] = float("nan")
        return p, t

    monkeypatch.setattr(qm.dg_utils, "do_quantile_mapping", introduce_gap)

    assert _run() == 1
    assert message in caplog.text
    assert not list((root / "control").iterdir())
    assert not meteo.batches


@pytest.mark.parametrize(
    ("setting", "value"),
    [
        ("SAPPHIRE_SYNC_MODE", "maintenance"),
        ("SAPPHIRE_SYNC_MODE", "initial"),
        ("ieasyhydroforecast_organization", "another"),
        ("ieasyhydroforecast_run_CM_models", "TRUE"),
        ("ieasyhydroforecast_ensemble_forcing_required", "true"),
    ],
)
def test_other_recap_paths_keep_the_original_issue_day_download(
    gateway, monkeypatch, setting, value
):
    root, recap, meteo = gateway
    monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", "recap")
    monkeypatch.setenv(setting, value)

    assert _run() == 1
    assert {(day, hour) for day, hour, _, _ in recap.calls} == {(ISSUE, 0)}
    assert (root / "control" / "control_a_P_control_member.csv").exists()
    assert not (root / "control" / "control_b_P_control_member.csv").exists()
    assert len(meteo.batches) == 2


def test_legacy_gateway_keeps_its_original_control_download(gateway, monkeypatch):
    root, recap, meteo = gateway
    monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", "legacy")
    monkeypatch.setenv("SAPPHIRE_API_ENABLED", "false")
    mock_download = Mock()
    legacy = SimpleNamespace(
        operational=SimpleNamespace(get_control_spinup_and_forecast=mock_download)
    )
    monkeypatch.setattr(qm.sapphire_dg_client.client, "SapphireDGClient", lambda **_: legacy)
    legacy_file = root / "legacy.csv"
    pd.DataFrame(
        [["header", "", ""]] * 7 + [["09.12.2026", 5.0, 2.0]],
        columns=["Station", "001", "001.1"],
    ).to_csv(legacy_file, index=False)
    mock_download.return_value = str(legacy_file)

    assert _run() == 0
    assert [call.kwargs["hru_code"] for call in mock_download.call_args_list] == list(STATIONS)
    assert len(list((root / "control").glob("*_control_member.csv"))) == 4
    assert not recap.calls
    assert not meteo.batches
