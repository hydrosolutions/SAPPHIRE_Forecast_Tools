"""Recap forcing contracts and cutover behaviour."""

from dataclasses import FrozenInstanceError
from datetime import UTC, date, datetime, time, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest
import Quantile_Mapping_OP as quantile_mapping
import recap_gateway
import requests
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


def _missing_weather_export():
    return ApiDataUnavailableError(
        "synthetic-secret", url="private", params={}, status_code=400, body={}
    )


def _candidate_export(issue, run_date, run_hour, variable, *, lead=11, codes=("00014",)):
    first = issue - timedelta(days=1)
    value = 0.001 if variable == "tp" else 278.15
    raw = _raw(first, lead + 2, 6, **dict.fromkeys(codes, value))
    cycle = pd.Timestamp(run_date, tz="UTC") + pd.Timedelta(hours=run_hour)
    tail = raw.index >= cycle
    raw["source"] = "era5_land"
    raw["source_run"] = raw.index.normalize().map(lambda row: row.isoformat())
    raw.loc[tail, "source"] = "ifs"
    raw.loc[tail, "source_run"] = cycle.isoformat()
    return raw


def _control_request(kwargs):
    return kwargs["forecast_run_date"], kwargs["forecast_run_hour"], kwargs["ifs_variable_name"]


def _select(recap, *, issue=ISSUE, lead=11, control_hrus=("control",), ensemble_hrus=(), **kwargs):
    return recap.select_weather(
        control_hrus,
        ensemble_hrus,
        issue - timedelta(days=30),
        issue,
        required_last_day=issue + timedelta(days=lead),
        **kwargs,
    )



@pytest.mark.parametrize("staged", [False, True])
@pytest.mark.parametrize(
    ("day_offset", "hours", "expected_hour"),
    [
        (0, (0, 3, 6, 9, 12, 18), 12),
        (0, (0, 3, 6, 12, 18), 0),
        (-1, (0, 3, 6, 9, 12, 18), 0),
    ],
    ids=["documented-transition", "missing-interval", "wrong-day"],
)
def test_noon_cycle_validates_ifs_cadence_transition(recap, staged, day_offset, hours, expected_hour):
    day = pd.Timestamp(YESTERDAY, tz="UTC") + pd.Timedelta(days=6 + day_offset)

    def export(**kwargs):
        run_date, hour, variable = _control_request(kwargs)
        if run_date == ISSUE:
            raise _missing_weather_export()
        raw = _candidate_export(ISSUE, run_date, hour, variable)
        if hour == 0:
            return raw
        # Recap timestamps precipitation at the start of its accumulation interval.
        before_noon, after_noon = (0.001, 0.002) if variable == "tp" else (273.15, 285.15)
        values = {
            "00014": [before_noon if h < 12 else after_noon for h in hours],
            "source": "ifs",
            "source_run": pd.Timestamp(YESTERDAY, tz="UTC") + pd.Timedelta(hours=12),
        }
        mixed = pd.DataFrame(values, index=day + pd.to_timedelta(hours, unit="h"))
        return pd.concat([raw.loc[raw.index.normalize() != day], mixed]).sort_index()

    recap.client.ecmwf.operational.side_effect = export
    if staged:
        frame = _select(recap).control["control"]
    else:
        frame = recap.select_operational_control_weather(
            ["control"], YESTERDAY, ISSUE, required_last_day=DAY_11
        )["control"]

    calls = recap.client.ecmwf.operational.call_args_list
    assert calls[-1].kwargs["forecast_run_hour"] == expected_hour
    row = frame.loc[frame.date == day.tz_localize(None)].iloc[0]
    assert row["code"] == "00014"
    expected_p, expected_t = (8.0, 6.0) if expected_hour == 12 else (4.0, 5.0)
    assert row["P"] == pytest.approx(expected_p)
    assert row["T"] == pytest.approx(expected_t)


def test_select_current_cycle_stages_every_control_hru_without_ensemble(recap):
    def export(**kwargs):
        return _candidate_export(ISSUE, *_control_request(kwargs), codes=("00014", "00023"))

    recap.client.ecmwf.operational.side_effect = export

    selected = _select(
        recap,
        control_hrus=("control", "neighbor"),
        expected_control_codes={"control": {"00014"}},
    )

    assert selected.cycle == datetime(2026, 11, 25, tzinfo=UTC)
    assert selected.last_day == ISSUE + timedelta(days=11)
    assert list(selected.control) == ["control", "neighbor"]
    assert selected.control["control"].columns.tolist() == ["date", "code", "P", "T"]
    assert set(selected.control["control"].code) == {"00014", "00023"}
    assert selected.control["control"].P.unique().tolist() == [4.0]
    assert selected.control["control"]["T"].unique().tolist() == [5.0]
    assert selected.ensemble == {}
    recap.client.ecmwf.ifs_forecast.assert_not_called()
    assert [
        _control_request(call.kwargs) for call in recap.client.ecmwf.operational.call_args_list
    ] == [(ISSUE, 0, "tp"), (ISSUE, 0, "2t"), (ISSUE, 0, "tp"), (ISSUE, 0, "2t")]
    with pytest.raises(FrozenInstanceError):
        selected.last_day = ISSUE
    with pytest.raises(TypeError):
        selected.control["new"] = pd.DataFrame()


@pytest.mark.parametrize("fallback_hour", [12, 0])
def test_select_bounds_cycle_order_across_year_rollover(recap, fallback_hour):
    issue = date(2027, 1, 1)
    previous = date(2026, 12, 31)

    def export(**kwargs):
        run_date, hour, variable = _control_request(kwargs)
        if run_date == issue:
            raise _missing_weather_export()
        return _candidate_export(
            issue, run_date, hour, variable, lead=11 if hour == fallback_hour else 9
        )

    recap.client.ecmwf.operational.side_effect = export

    selected = _select(recap, issue=issue)

    assert selected.cycle == datetime(2026, 12, 31, fallback_hour, tzinfo=UTC)
    expected = [(issue, 0, "tp"), (previous, 12, "tp"), (previous, 12, "2t")]
    if fallback_hour == 0:
        expected.extend([(previous, 0, "tp"), (previous, 0, "2t")])
    assert [
        _control_request(call.kwargs) for call in recap.client.ecmwf.operational.call_args_list
    ] == expected


def test_select_restarts_all_streams_if_an_ensemble_member_is_missing(recap):
    def control(**kwargs):
        return _candidate_export(ISSUE, *_control_request(kwargs), lead=12)

    def ensemble(**kwargs):
        if kwargs["run_date"] == ISSUE and kwargs["member"] == 50:
            raise _missing_weather_export()
        return _candidate_export(
            ISSUE, kwargs["run_date"], kwargs["run_hour"], kwargs["variable"], codes=("Basin",)
        )

    recap.client.ecmwf.operational.side_effect = control
    recap.client.ecmwf.ifs_forecast.side_effect = ensemble

    selected = _select(
        recap, ensemble_hrus=("ensemble",), expected_ensemble_names={"ensemble": {"Basin"}}
    )

    previous = ISSUE - timedelta(days=1)
    assert selected.cycle == datetime.combine(
        previous, datetime.min.time(), tzinfo=UTC
    ) + timedelta(hours=12)
    assert selected.last_day == ISSUE + timedelta(days=12)
    assert [
        _control_request(call.kwargs) for call in recap.client.ecmwf.operational.call_args_list
    ] == [(ISSUE, 0, "tp"), (ISSUE, 0, "2t"), (previous, 12, "tp"), (previous, 12, "2t")]
    calls = recap.client.ecmwf.ifs_forecast.call_args_list
    assert len(calls) == 199
    assert all(c.kwargs["run_date"] == previous and c.kwargs["run_hour"] == 12 for c in calls[99:])
    assert [(c.kwargs["member"], c.kwargs["variable"]) for c in calls[99:]] == [
        (member, variable) for member in range(1, 51) for variable in ("tp", "2t")
    ]
    staged = selected.ensemble["ensemble"]
    assert staged.date.max().date() == ISSUE + timedelta(days=11)
    assert staged.groupby("ensemble_member").size().to_dict() == dict.fromkeys(range(1, 51), 13)
    assert staged.code.unique().tolist() == ["ensemble"]
    assert staged.name.unique().tolist() == ["Basin"]


def test_select_december_short_and_mixed_cycles_exhaust_as_unavailable(recap):
    issue = date(2026, 12, 10)

    def export(**kwargs):
        run_date, hour, variable = _control_request(kwargs)
        if run_date == issue:
            raise _missing_weather_export()
        raw = _candidate_export(issue, run_date, hour, variable, lead=10)
        if hour == 12:
            extra = raw.loc[[pd.Timestamp("2026-12-15T00:00:00Z")]].copy()
            extra.index += pd.Timedelta(hours=3)
            return pd.concat([raw, extra])
        # The previous 00Z has nine complete future days and a partial tenth.
        return raw.iloc[:-3]

    recap.client.ecmwf.operational.side_effect = export

    with pytest.raises(RecapWeatherUnavailable) as exc:
        _select(recap, issue=issue, lead=10)

    assert "2026-12-09T12:00:00+00:00" in str(exc.value)
    assert "2026-12-09T00:00:00+00:00" in str(exc.value)
    assert "2026-12-09 through 2026-12-20" in str(exc.value)
    assert "synthetic-secret" not in str(exc.value)
    assert recap.client.ecmwf.operational.call_count == 5


@pytest.mark.parametrize(
    "missing_data",
    ["empty", "no-complete-day", "missing-geometry", "geometry-missing-one-variable", "nonfinite"],
)
def test_select_well_formed_insufficient_coverage_can_advance(recap, missing_data):
    def export(**kwargs):
        run_date, hour, variable = _control_request(kwargs)
        raw = _candidate_export(ISSUE, run_date, hour, variable)
        if run_date != ISSUE:
            return raw.assign(**{"00023": raw["00014"]})
        if missing_data == "empty":
            return raw.assign(**{"00023": raw["00014"]}).iloc[:0]
        if missing_data == "no-complete-day":
            return raw.assign(**{"00023": raw["00014"]}).iloc[:1]
        if missing_data == "geometry-missing-one-variable" and variable == "2t":
            return raw.assign(**{"00023": raw["00014"]})
        if missing_data == "nonfinite":
            raw["00023"] = float("inf")
        return raw

    recap.client.ecmwf.operational.side_effect = export

    selected = _select(recap, expected_control_codes={"control": {"00023"}})

    assert selected.cycle.hour == 12
    assert recap.client.ecmwf.operational.call_count == 4


@pytest.mark.parametrize(
    "failure",
    ["authentication", "transport", "schema", "timestamps", "provenance", "missing-provenance"],
)
def test_select_fatal_errors_never_switch_cycles(recap, monkeypatch, failure):
    def export(**kwargs):
        if failure == "authentication":
            raise ApiRequestError(
                "synthetic-secret", url="private", params={}, status_code=403, body={}
            )
        if failure == "transport":
            raise requests.exceptions.Timeout("synthetic-secret")
        raw = _candidate_export(ISSUE, *_control_request(kwargs))
        if failure == "schema":
            raw["00014"] = "synthetic-secret"
        if failure == "timestamps":
            raw = pd.concat([raw, raw.iloc[[0]]])
        if failure == "provenance":
            raw.loc[raw.source.eq("ifs"), "source_run"] = "2026-11-24T00:00:00Z"
        if failure == "missing-provenance":
            raw = raw.drop(columns="source_run")
        return raw

    monkeypatch.setattr(recap_gateway, "sleep", lambda seconds: None)
    recap.client.ecmwf.operational.side_effect = export

    with pytest.raises(RecapForcingError) as exc:
        _select(recap)

    assert not isinstance(exc.value, RecapWeatherUnavailable)
    assert "synthetic-secret" not in str(exc.value)
    assert recap.client.ecmwf.operational.call_count == (2 if failure == "transport" else 1)
    assert all(
        _control_request(c.kwargs) == (ISSUE, 0, "tp")
        for c in recap.client.ecmwf.operational.call_args_list
    )


def test_select_retains_real_final_day_values_for_each_geometry(recap):
    final_day = pd.Timestamp(ISSUE + timedelta(days=11), tz="UTC")

    def export(**kwargs):
        run_date, hour, variable = _control_request(kwargs)
        raw = _candidate_export(ISSUE, run_date, hour, variable, lead=12, codes=("00014", "00023"))
        raw.loc[raw.index > final_day + pd.Timedelta(hours=18), "00023"] = float("nan")
        if variable == "tp":
            raw.loc[final_day, "00023"] = float("nan")
        return raw

    recap.client.ecmwf.operational.side_effect = export

    selected = _select(recap, lead=10)

    assert selected.last_day == ISSUE + timedelta(days=10)
    frame = selected.control["control"].set_index(["date", "code"])
    final = frame.loc[final_day.tz_localize(None)]
    assert final.loc["00014"].to_dict() == {"P": 4.0, "T": 5.0}
    assert pd.isna(final.loc["00023", "P"])
    assert final.loc["00023", "T"] == 5.0
    assert frame.loc[(final_day.tz_localize(None) + pd.Timedelta(days=1), "00014"), "P"] == 4.0
    with pytest.raises(RecapWeatherUnavailable):
        _select(recap, lead=11)


def test_select_rejects_partial_unpaired_data_after_missing_final_day(recap):
    def export(**kwargs):
        run_date, hour, variable = _control_request(kwargs)
        raw = _candidate_export(ISSUE, run_date, hour, variable, lead=10)
        if variable == "tp":
            partial = raw.iloc[[-1]].copy()
            partial.index = pd.DatetimeIndex(
                [pd.Timestamp(ISSUE, tz="UTC") + pd.Timedelta(days=12)]
            )
            return pd.concat([raw, partial])
        return raw

    recap.client.ecmwf.operational.side_effect = export

    with pytest.raises(RecapWeatherUnavailable, match="interior weather gap on 2026-12-06"):
        _select(recap, lead=10)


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
