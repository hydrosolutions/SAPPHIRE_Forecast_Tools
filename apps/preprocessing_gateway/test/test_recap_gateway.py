"""Recap forcing contracts and cutover behaviour."""

from datetime import UTC, date, datetime, time, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest
import Quantile_Mapping_OP as quantile_mapping
import recap_gateway
import snow_data_operational
from recap_client import ApiDataUnavailableError, ApiRequestError
from recap_gateway import (
    RecapForcingError,
    RecapGateway,
    RecapWeatherUnavailable,
    recap_snow_variables,
    use_recap_gateway,
)

ISSUE = date(2026, 11, 25)
YESTERDAY = ISSUE - timedelta(days=1)
DAY_10 = ISSUE + timedelta(days=10)
DAY_11 = ISSUE + timedelta(days=11)


def _raw(first_day, days, step, **geometries):
    time = pd.date_range(first_day, periods=days * (24 // step), freq=f"{step}h", tz="UTC")
    return pd.DataFrame(
        {**geometries, "source": "sample", "source_meta": "metadata", "source_run": time[0]},
        index=time.rename("time"),
    )


def _control_export(
    *,
    forecast_run_date,
    forecast_run_hour,
    ifs_variable_name,
    last_day=DAY_11,
    codes=("00014",),
    **kwargs,
):
    cycle = datetime.combine(forecast_run_date, time(forecast_run_hour), tzinfo=UTC)
    value = 0.001 if ifs_variable_name == "tp" else 278.15
    raw = _raw(YESTERDAY, (last_day - YESTERDAY).days + 1, 6, **dict.fromkeys(codes, value))
    raw["source"] = "ifs"
    raw.loc[raw.index < cycle, "source"] = "era5_land"
    return raw.assign(source_run=cycle)


def _missing_control_export():
    return ApiDataUnavailableError("missing", url="private", params={}, status_code=400, body={})


@pytest.fixture
def recap(monkeypatch):
    client = SimpleNamespace(ecmwf=Mock(), snow=Mock())
    monkeypatch.setattr(recap_gateway, "RecapClient", Mock(return_value=client))
    return RecapGateway("synthetic-test-key")


@pytest.mark.parametrize(
    ("organization", "setting", "expected"),
    [
        ("kghm", None, True),
        ("kghm", "legacy", False),
        ("tjhm", None, False),
        ("uzhm", "recap", True),
    ],
)
def test_provider_defaults_to_recap_only_for_kyrgyz(monkeypatch, organization, setting, expected):
    monkeypatch.setenv("ieasyhydroforecast_organization", organization)
    if setting is None:
        monkeypatch.delenv("SAPPHIRE_DG_PROVIDER", raising=False)
    else:
        monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", setting)
    assert use_recap_gateway() is expected


def test_invalid_provider_fails_before_ingestion(monkeypatch):
    monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", "unknown")
    with pytest.raises(ValueError, match="SAPPHIRE_DG_PROVIDER"):
        use_recap_gateway()


def test_normalizes_complete_utc_weather_days_and_preserves_basin_names(recap):
    first = ISSUE - timedelta(days=1)
    p = _raw(first, 12, 6, **{"00014": 0.001})
    t = _raw(first, 12, 6, **{"00014": 278.15})
    partial = _raw(ISSUE + timedelta(days=11), 1, 6, **{"00014": 279.15}).iloc[:1]
    recap.client.ecmwf.operational.side_effect = [p, pd.concat([t, partial])]

    result = recap.operational_weather("control", first, ISSUE)

    assert result.to_dict("records") == [
        {"date": pd.Timestamp(first) + pd.Timedelta(days=day), "code": "00014", "P": 4.0, "T": 5.0}
        for day in range(12)
    ]
    calls = recap.client.ecmwf.operational.call_args_list
    assert [call.kwargs["ifs_variable_name"] for call in calls] == ["tp", "2t"]
    assert all(call.kwargs["forecast_run_date"] == ISSUE for call in calls)
    assert all(call.kwargs["forecast_run_hour"] == 0 for call in calls)


def test_rejects_a_partial_weather_day_with_missing_basin_values(recap):
    first = ISSUE - timedelta(days=1)
    p = _raw(first, 12, 6, **{"00014": 0.001, "00023": 0.002})
    t = _raw(first, 12, 6, **{"00014": 278.15, "00023": 277.15})
    p.loc[p.index[-1], "00023"] = float("nan")
    recap.client.ecmwf.operational.side_effect = [p, t]

    with pytest.raises(RecapForcingError, match="lacks complete daily forcing"):
        recap.operational_weather("control", first, ISSUE)


def test_operational_control_selection_keeps_nominal_conversion_and_geometry(recap):
    export = recap.client.ecmwf.operational
    export.side_effect = _control_export
    load_previous = Mock(return_value={"control": {"00023"}})

    result = recap.select_operational_control_weather(
        ["control"],
        YESTERDAY,
        ISSUE,
        required_last_day=DAY_11,
        load_previous_control_codes=load_previous,
    )

    load_previous.assert_not_called()
    assert list(result) == ["control"]
    assert result["control"].to_dict("records") == [
        {"date": day, "code": "00014", "P": 4.0, "T": 5.0}
        for day in pd.date_range(YESTERDAY, DAY_11)
    ]
    assert [call.kwargs["ifs_variable_name"] for call in export.call_args_list] == ["tp", "2t"]
    assert all(call.kwargs["forecast_run_date"] == ISSUE for call in export.call_args_list)
    assert all(call.kwargs["forecast_run_hour"] == 0 for call in export.call_args_list)


@pytest.mark.parametrize("failure", ["missing", "empty", "short"])
def test_operational_control_uses_newest_complete_previous_cycle(recap, failure):
    def fetch(**kwargs):
        if kwargs["forecast_run_date"] == ISSUE:
            if failure == "missing":
                raise _missing_control_export()
            raw = _control_export(**kwargs, last_day=DAY_10 - timedelta(days=1))
            return raw.iloc[:0] if failure == "empty" else raw
        if kwargs["forecast_run_hour"] != 12:
            pytest.fail("previous 00Z must not be called when previous 12Z is complete")
        return _control_export(**kwargs)

    recap.client.ecmwf.operational.side_effect = fetch
    result = recap.select_operational_control_weather(
        ["control"], YESTERDAY, ISSUE, required_last_day=DAY_11
    )

    assert result["control"].date.min() == pd.Timestamp(YESTERDAY)
    assert result["control"].date.max() == pd.Timestamp(DAY_11)


def test_operational_control_restarts_all_hrus_and_keeps_observed_geometries(recap):
    def fetch(**kwargs):
        day, hour = kwargs["forecast_run_date"], kwargs["forecast_run_hour"]
        second = kwargs["hru_code"] == "second"
        temperature = kwargs["ifs_variable_name"] == "2t"
        if (day, second, temperature) == (ISSUE, True, True):
            raise _missing_control_export()
        codes = ("00014", "00023") if second and hour != 12 else ("00014",)
        raw = _control_export(**kwargs, codes=codes)
        if not temperature:
            raw[list(codes)] *= 3 if day == ISSUE else 2 if hour == 12 else 1
        return raw

    export = recap.client.ecmwf.operational
    export.side_effect = fetch
    load_previous = Mock(return_value={"first": {"00014"}})
    result = recap.select_operational_control_weather(
        ["first", "second"],
        YESTERDAY,
        ISSUE,
        required_last_day=DAY_11,
        load_previous_control_codes=load_previous,
    )

    load_previous.assert_called_once_with()
    assert list(result) == ["first", "second"]
    assert result["first"].P.eq(4.0).all()
    assert result["second"].P.eq(4.0).all()
    assert set(result["second"].code) == {"00014", "00023"}
    assert [call.kwargs["hru_code"] for call in export.call_args_list[-4:]] == [
        "first",
        "first",
        "second",
        "second",
    ]


@pytest.mark.parametrize("last_day", [DAY_10, DAY_11])
def test_operational_control_applies_exact_forecast_horizon(recap, last_day):
    def fetch(**kwargs):
        nominal = kwargs["forecast_run_date"] == ISSUE
        return _control_export(**kwargs, last_day=DAY_10 if nominal else DAY_11)

    export = recap.client.ecmwf.operational
    export.side_effect = fetch
    result = recap.select_operational_control_weather(
        ["control"], YESTERDAY, ISSUE, required_last_day=last_day
    )

    assert result["control"].date.max() == pd.Timestamp(last_day)
    assert export.call_args.kwargs["forecast_run_date"] == (
        ISSUE if last_day == DAY_10 else YESTERDAY
    )


def test_operational_control_rejects_a_hole_on_imputable_day_and_trims_older_tail(recap):
    def fetch(**kwargs):
        nominal = kwargs["forecast_run_date"] == ISSUE
        raw = _control_export(**kwargs, last_day=DAY_11 + timedelta(days=2))
        gap = DAY_11 if nominal else DAY_11 + timedelta(days=1)
        return raw.loc[raw.index.date != gap]

    export = recap.client.ecmwf.operational
    export.side_effect = fetch
    result = recap.select_operational_control_weather(
        ["control"], YESTERDAY, ISSUE, required_last_day=DAY_10
    )

    assert result["control"].date.max() == pd.Timestamp(DAY_11)
    assert export.call_args.kwargs["forecast_run_date"] == YESTERDAY
    assert export.call_args.kwargs["forecast_run_hour"] == 12


@pytest.mark.parametrize("invalid", ["auth", "misclassified auth", "timestamps", "geometry values"])
def test_operational_control_stops_on_hard_errors_without_logging_credentials(recap, invalid):
    def fetch(**kwargs):
        if invalid in ("auth", "misclassified auth"):
            error = ApiRequestError if invalid == "auth" else ApiDataUnavailableError
            raise error("synthetic-test-key", url="private", params={}, status_code=403, body={})
        raw = _control_export(**kwargs)
        if invalid == "timestamps":
            return pd.concat([raw, raw.iloc[:1]])
        return raw.assign(**{"00014": "synthetic-test-key"})

    export = recap.client.ecmwf.operational
    export.side_effect = fetch
    with pytest.raises(RecapForcingError) as exc:
        recap.select_operational_control_weather(
            ["control"], YESTERDAY, ISSUE, required_last_day=DAY_10
        )

    assert not isinstance(exc.value, RecapWeatherUnavailable)
    assert "synthetic-test-key" not in str(exc.value)
    export.assert_called_once()


@pytest.mark.parametrize(
    "provenance",
    [
        {"source": "era5_land"},
        {"source_run": None},
        {"source_run": pd.Timestamp(YESTERDAY, tz="UTC")},
    ],
)
def test_operational_control_stops_on_malformed_fallback_provenance(recap, provenance):
    def fetch(**kwargs):
        if kwargs["forecast_run_date"] == ISSUE:
            raise _missing_control_export()
        return _control_export(**kwargs).assign(**provenance)

    export = recap.client.ecmwf.operational
    export.side_effect = fetch
    with pytest.raises(RecapForcingError, match="fallback") as exc:
        recap.select_operational_control_weather(
            ["control"], YESTERDAY, ISSUE, required_last_day=DAY_10
        )

    assert not isinstance(exc.value, RecapWeatherUnavailable)
    assert export.call_count == 2
    assert export.call_args.kwargs["forecast_run_hour"] == 12


def test_operational_control_stops_after_three_missing_cycles(recap):
    export = recap.client.ecmwf.operational
    export.side_effect = _missing_control_export()

    with pytest.raises(RecapWeatherUnavailable, match=str(ISSUE)):
        recap.select_operational_control_weather(
            ["control"], YESTERDAY, ISSUE, required_last_day=DAY_10
        )

    assert [
        (call.kwargs["forecast_run_date"], call.kwargs["forecast_run_hour"])
        for call in export.call_args_list
    ] == [(ISSUE, 0), (YESTERDAY, 12), (YESTERDAY, 0)]


def test_ensemble_keeps_every_member_on_the_same_weather_window(recap):
    p = _raw(ISSUE, 11, 6, Basin=0.002)
    t = _raw(ISSUE, 11, 6, Basin=282.15)
    recap.client.ecmwf.ifs_forecast.side_effect = [p, t] * 50

    result = recap.ensemble_weather("geometry", ISSUE, ISSUE + timedelta(days=10))

    assert result.groupby("ensemble_member").size().to_dict() == dict.fromkeys(range(1, 51), 11)
    assert result.code.unique().tolist() == ["geometry"]
    assert result.name.unique().tolist() == ["Basin"]
    assert result.P.unique().tolist() == [8.0]
    assert result["T"].unique().tolist() == [9.0]
    calls = recap.client.ecmwf.ifs_forecast.call_args_list
    assert [(call.kwargs["member"], call.kwargs["variable"]) for call in calls] == [
        (member, variable) for member in range(1, 51) for variable in ("tp", "2t")
    ]
    assert all(call.kwargs["run_date"] == ISSUE for call in calls)


def test_reanalysis_uses_recaps_historical_products(recap):
    raw_p = _raw(ISSUE, 1, 1, **{"00014": 0.001})
    raw_t = _raw(ISSUE, 1, 1, **{"00014": 275.15})
    recap.client.ecmwf.era5_land_reanalysis.side_effect = [raw_p, raw_t]

    result = recap.weather_reanalysis("control", ISSUE, ISSUE)

    assert result.iloc[0].to_dict() == {
        "code": "00014",
        "date": pd.Timestamp(ISSUE),
        "P": 24.0,
        "T": 2.0,
    }
    assert [
        call.kwargs["variable"] for call in recap.client.ecmwf.era5_land_reanalysis.call_args_list
    ] == ["total_precipitation", "2m_temperature"]


def test_snow_filters_intentionally_absent_depth_and_preserves_band_structure(recap):
    assert recap_snow_variables(["HS", "SWE", " ROF "]) == ["SWE", "RoF"]
    raw = _raw(ISSUE, 1, 3, **{"SITE_371_1": 2.0, "SITE_371_3": 4.0})
    recap.client.snow.reanalysis.return_value = raw

    swe = recap.snow_reanalysis("geometry", "SWE", ISSUE, ISSUE).iloc[0]
    runoff = recap.snow_reanalysis("geometry", "RoF", ISSUE, ISSUE).iloc[0]

    assert (swe["code"], swe["SWE_1"], swe["SWE_3"], swe["SWE"]) == ("SITE_371", 2.0, 4.0, 3.0)
    assert (runoff["code"], runoff["RoF_1"], runoff["RoF_3"], runoff["RoF"]) == (
        "SITE_371",
        16.0,
        32.0,
        24.0,
    )


def test_snow_uses_previous_noon_cycle_only_for_an_unavailable_current_export(recap):
    start = ISSUE - timedelta(days=1)
    recap.client.snow.operational.side_effect = [
        ApiDataUnavailableError("missing", url="private", params={}, status_code=400, body={}),
        _raw(start, 10, 3, **{"00014": 1.0}),
    ]

    result = recap.operational_snow("geometry", "SWE", start, ISSUE)

    assert result.date.max() == pd.Timestamp(ISSUE + timedelta(days=8))
    assert [
        (call.kwargs["forecast_run_date"], call.kwargs["forecast_run_hour"])
        for call in recap.client.snow.operational.call_args_list
    ] == [(ISSUE, 0), (start, 12)]


def test_authentication_failures_exclude_credentials_and_do_not_switch_cycles(recap):
    recap.client.snow.operational.side_effect = ApiRequestError(
        "synthetic-test-key",
        url="https://example.test/?api_key=synthetic-test-key",
        params={"api_key": "synthetic-test-key"},
        status_code=403,
        body={},
    )

    with pytest.raises(RecapForcingError, match=r"failed \(HTTP 403\)") as exc:
        recap.operational_snow("geometry", "SWE", ISSUE, ISSUE)

    assert "synthetic-test-key" not in str(exc.value)
    assert exc.value.__suppress_context__
    recap.client.snow.operational.assert_called_once()


def test_publication_masks_only_existing_superseded_future_weather(monkeypatch):
    monkeypatch.setenv("SAPPHIRE_API_ENABLED", "true")
    client = Mock()
    client.readiness_check.return_value = True
    client.read_meteo.return_value = pd.DataFrame(
        [
            {"code": "00014", "date": "2026-12-06", "value": 2.5, "norm": 1.3},
            {"code": "00015", "date": "2026-12-06", "value": 4.5, "norm": None},
            {"code": "00014", "date": "2026-12-07", "value": None, "norm": None},
        ]
    )
    client.write_meteo.return_value = 2
    monkeypatch.setattr(quantile_mapping, "SapphirePreprocessingClient", Mock(return_value=client))
    forcing = pd.DataFrame({"code": ["00014"], "date": [pd.Timestamp("2026-12-05")], "P": [3.0]})

    assert quantile_mapping._write_meteo_to_api(forcing, "P", "control", recap_issue_date=ISSUE)

    records = client.write_meteo.call_args.args[0]
    assert [
        (record["code"], record["date"], record["value"], record["norm"]) for record in records
    ] == [
        ("00014", "2026-12-05", 3.0, None),
        ("00014", "2026-12-06", None, 1.3),
    ]
    assert client.read_meteo.call_args.kwargs["start_date"] == "2026-12-06"


@pytest.mark.parametrize(
    ("sync_mode", "published_rows"), [("operational", 10), ("maintenance", 11)]
)
def test_recap_snow_publishes_according_to_sync_mode(
    tmp_path, recap, monkeypatch, sync_mode, published_rows
):
    monkeypatch.setenv("SAPPHIRE_SYNC_MODE", sync_mode)
    output = tmp_path / "SWE"
    output.mkdir()
    existing = output / "geometry_SWE.csv"
    pd.DataFrame(
        {
            "date": ["2026-01-01", "2026-12-12"],
            "code": ["14", "14"],
            "SWE": [1.5, 9.0],
        }
    ).to_csv(existing, index=False)
    start = ISSUE - timedelta(days=1)
    recap.client.snow.operational.return_value = _raw(start, 10, 3, **{"14": 2.0})
    write = Mock(return_value=False)
    monkeypatch.setattr(snow_data_operational.dg_utils, "write_snow_to_api", write)

    assert snow_data_operational.get_snow_data_operational(
        recap,
        "geometry",
        "SWE",
        start.isoformat(),
        tmp_path,
        tmp_path,
        forecast_date=ISSUE,
    )

    actual = pd.read_csv(existing)
    assert actual.iloc[0].date == "2026-01-01"
    assert actual.iloc[0].SWE == 1.5
    assert actual.date.max() == "2026-12-03"
    assert len(write.call_args.args[0]) == published_rows
