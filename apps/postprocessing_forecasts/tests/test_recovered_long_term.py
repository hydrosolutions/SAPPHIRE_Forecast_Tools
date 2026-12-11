"""Latest LT handoff tests with synthetic station identities and values only."""

import copy
import datetime as dt
import json
import os
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path

import pandas as pd
import pytest
from long_term_recovery_io import destination_hash, identity, key_tuple
from src.recovered_long_term import (
    ExactLongTermSkillRoster,
    consume_handoff,
    plan_exact_scope_products,
    read_exact_skill_roster,
    repair_exact_scope,
)


class Client:
    def __init__(self, rows):
        self.rows = {key_tuple(r): copy.deepcopy(r) for r in rows}
        self.writes = []
        self.fail = False
        self.corrupt = False
        self.fail_model = None

    def read_long_term_forecasts(self, **query):
        if query["model"] == self.fail_model:
            raise RuntimeError("synthetic read failure")
        rows = [
            r
            for r in self.rows.values()
            if all(
                r[k] == query[q]
                for k, q in [
                    ("code", "code"),
                    ("model_type", "model"),
                    ("date", "start_date"),
                    ("horizon_type", "horizon_type"),
                    ("horizon_value", "horizon_value"),
                ]
            )
        ]
        return pd.DataFrame(copy.deepcopy(rows[query["skip"] : query["skip"] + query["limit"]]))

    def write_long_forecasts(self, rows):
        if self.fail:
            raise RuntimeError("synthetic write failure")
        self.writes.extend(copy.deepcopy(rows))
        for row in rows:
            stored = copy.deepcopy(row)
            if self.corrupt:
                stored["q"] += 1
            self.rows[key_tuple(row)] = stored
        return len(rows)


def row(
    model="GBT",
    flag=0,
    horizon="month",
    lead=0,
    issue="2026-11-10",
    start="2026-11-01",
    end="2026-11-30",
    q=10.0,
):
    model = {"LR_BASE": "LR_Base", "NAIVE_MEAN": "Naive Mean", "SKILLED_MEAN": "Skilled Mean"}.get(
        model, model
    )
    return dict(
        horizon_type=horizon,
        horizon_value=lead,
        code="90001",
        date=issue,
        model_type=model,
        valid_from=start,
        valid_to=end,
        flag=flag,
        q=q,
        q05=2.0,
        q10=3.0,
        q25=4.0,
        q50=q,
        q75=16.0,
        q90=17.0,
        q95=18.0,
    )


def handoff(tmp_path, rows, *, reference="2026-11-18", scope=None):
    base = identity(rows[0]) if scope is None else scope
    scope = {k: v for k, v in base.items() if k != "model_type"}
    scope.update(
        sources=[identity(r) for r in rows], triggers=[identity(r) for r in rows if r["flag"] == 1]
    )
    path = tmp_path / "handoff.json"
    path.write_text(
        json.dumps(
            dict(
                schema_version=1,
                destination_hash=destination_hash(),
                forecast_date=reference,
                scopes=[scope],
            )
        )
    )
    return path


def skills(client, scope):
    frame = pd.DataFrame(
        [
            dict(
                code="90001",
                model_short=model,
                horizon_value=scope["horizon_value"],
                month_in_year=11,
                quarter_in_year=4,
                season_in_year=scope["horizon_value"],
                n_pairs=100,
                nse=0.9,
                sdivsigma=0.5,
                accuracy=90,
                mae=1.0,
                delta=1.0,
            )
            for model in ["GBT", "LR_Base", "LR_SM"]
        ]
    )
    return frame


def consume(path, client, reference="2026-11-18"):
    return consume_handoff(path, reference, client, skills_reader=skills)


def test_excluded_issue_in_existing_handoff_is_skipped_before_io(tmp_path, monkeypatch):
    excluded_issue, allowed_issue = "2026-11-10", "2026-11-15"
    allowed_rows = [row(flag=1, issue=allowed_issue), row("LR_BASE", issue=allowed_issue, q=14.0)]
    path = handoff(tmp_path, allowed_rows)
    document = json.loads(path.read_text())
    excluded_rows = [row(flag=1, issue=excluded_issue), row("LR_BASE", issue=excluded_issue)]
    handoff(tmp_path, excluded_rows)
    document["scopes"] = json.loads(path.read_text())["scopes"] + document["scopes"]
    path.write_text(json.dumps(document))
    before = path.read_bytes()
    client = Client(excluded_rows + allowed_rows)
    read_forecasts = client.read_long_term_forecasts

    def read_allowed_issue(**query):
        assert query["start_date"] == allowed_issue
        return read_forecasts(**query)

    monkeypatch.setattr(client, "read_long_term_forecasts", read_allowed_issue)
    result = consume_handoff(
        path,
        "2026-11-18",
        client,
        skills_reader=skills,
        excluded_issue_dates=[dt.date.fromisoformat(excluded_issue)],
    )

    assert result == dict(written=2, unchanged=0, blocked=0, errors=[])
    assert {value["date"] for value in client.writes} == {allowed_issue}
    assert path.read_bytes() == before


def test_rebuild_preserves_raw_rows_and_observation_metadata(tmp_path):
    raw = [row(flag=1), row("LR_BASE", q=14.0)]
    aggregate = dict(row("NAIVE_MEAN"), q_obs=7.0, composition="GBT,LR_BASE")
    client = Client([*raw, aggregate])
    before = {key_tuple(r): copy.deepcopy(r) for r in raw}
    result = consume(handoff(tmp_path, raw), client)
    assert not result["errors"] and result["written"] == 2
    assert {r["model_type"] for r in client.writes} == {"Naive Mean", "Skilled Mean"}
    assert all(r["flag"] == 1 and r["date"] == "2026-11-10" for r in client.writes)
    assert client.rows[key_tuple(aggregate)]["q_obs"] == 7.0
    assert all(client.rows[k] == v for k, v in before.items())
    again = consume(handoff(tmp_path, raw), client)
    assert not again["errors"] and again["written"] == 0


def test_pp_failure_retries_from_same_api_recovery_trigger(tmp_path):
    raw = [row(flag=1), row("LR_BASE", q=14.0)]
    client = Client(raw)
    client.fail = True
    path = handoff(tmp_path, raw)
    assert consume(path, client)["errors"]
    client.fail = False
    result = consume(handoff(tmp_path, raw, reference="2026-11-19"), client, "2026-11-19")
    assert not result["errors"] and result["written"] == 2


def test_flag_zero_only_cannot_authorize_rebuild(tmp_path):
    raw = [row(), row("LR_BASE")]
    client = Client(raw)
    assert consume(handoff(tmp_path, raw), client)["errors"]
    assert not client.writes


@pytest.mark.parametrize("change", ["destination", "reference", "window", "trigger"])
def test_wrong_authorization_is_rejected(tmp_path, change):
    raw = [row(flag=1), row("LR_BASE")]
    client = Client(raw)
    path = handoff(tmp_path, raw)
    doc = json.loads(path.read_text())
    if change == "destination":
        doc["destination_hash"] = "wrong"
    elif change == "reference":
        doc["forecast_date"] = "2026-11-17"
    elif change == "window":
        doc["scopes"][0]["date"] = "2026-09-10"
    else:
        client.rows[key_tuple(raw[0])]["flag"] = 0
    path.write_text(json.dumps(doc))
    if change in {"destination", "reference"}:
        with pytest.raises(ValueError):
            consume(path, client)
    else:
        assert consume(path, client)["errors"]
    assert not client.writes


def test_read_uncertainty_never_builds_partial_membership(tmp_path):
    raw = [row(flag=1), row("LR_BASE")]
    client = Client(raw)
    client.fail_model = "LR_Base"
    assert consume(handoff(tmp_path, raw), client)["errors"]
    assert not client.writes


def test_full_derived_readback_required(tmp_path):
    raw = [row(flag=1), row("LR_BASE")]
    client = Client(raw)
    client.corrupt = True
    assert consume(handoff(tmp_path, raw), client)["errors"]


def test_existing_membership_cannot_shrink(tmp_path):
    raw = [row(flag=1), row("LR_BASE")]
    old = dict(row("NAIVE_MEAN"), composition="GBT,LR_BASE,LR_SM")
    client = Client([*raw, old])
    result = consume(handoff(tmp_path, raw), client)
    assert result["errors"]
    assert client.rows[key_tuple(old)] == old


def quarter_rows():
    issue = "2026-09-25"
    native = row(
        "LR_BASE",
        horizon="quarter",
        lead=1,
        issue=issue,
        start="2026-10-01",
        end="2026-12-31",
        q=16.0,
    )
    monthly = [
        row(
            "GBT",
            flag=1 if lead == 1 else 0,
            lead=lead,
            issue=issue,
            start=start,
            end=end,
            q=10.0 + lead,
        )
        for lead, start, end in [
            (1, "2026-10-01", "2026-10-31"),
            (2, "2026-11-01", "2026-11-30"),
            (3, "2026-12-01", "2026-12-31"),
        ]
    ]
    return native, monthly


@pytest.mark.parametrize("flag", ["true", "false"])
def test_quarter_triplet_preserves_issue_and_healthy_native_collision(tmp_path, monkeypatch, flag):
    monkeypatch.setenv("SAPPHIRE_SKILL_LEAD_AWARE", flag)
    native, monthly = quarter_rows()
    collision = dict(native, model_type="GBT", q=99.0)
    client = Client([native, *monthly, collision])
    path = handoff(tmp_path, [native, *monthly], reference="2026-10-18", scope=identity(native))
    result = consume(path, client, "2026-10-18")
    assert not result["errors"]
    assert client.rows[key_tuple(collision)] == collision
    assert client.rows[key_tuple(native)] == native
    assert client.writes and all(
        r["date"] == "2026-09-25" and r["horizon_value"] == 1 for r in client.writes
    )
    assert all(r["model_type"] in {"Naive Mean", "Skilled Mean"} for r in client.writes)


def test_discarded_direct_quarter_trigger_does_not_authorize_monthly_rebuild(tmp_path):
    native, monthly = quarter_rows()
    for r in monthly:
        r["flag"] = 0
    ignored = dict(native, model_type="GBT", flag=1)
    raw = [native, ignored, *monthly]
    client = Client(raw)
    result = consume(
        handoff(tmp_path, raw, reference="2026-10-18", scope=identity(native)), client, "2026-10-18"
    )
    assert not result["errors"] and result["blocked"] == 1 and not client.writes


def test_native_lr_precedes_monthly_lr_fallback(tmp_path):
    native, monthly = quarter_rows()
    for r in monthly:
        r["model_type"] = "LR_Base"
    other = dict(native, model_type="LR_SM", q=20.0)
    raw = [native, other, *monthly]
    client = Client(raw)
    result = consume(
        handoff(tmp_path, raw, reference="2026-10-18", scope=identity(native)), client, "2026-10-18"
    )
    assert not result["errors"] and result["blocked"] == 1 and not client.writes


def test_consumer_import_needs_no_lt_model_packages():
    root = Path(__file__).resolve().parents[1]
    code = """import sys
class Block:
 def find_spec(self, fullname, path=None, target=None):
  if fullname.split('.')[0] in {'lt_forecasting','lt_recovery','run_forecast','config_forecast'}:
   raise RuntimeError('LT model import attempted')
sys.meta_path.insert(0,Block())
import src.recovered_long_term
"""
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=root,
        env=dict(os.environ, SAPPHIRE_TEST_ENV="True"),
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


def test_recovered_member_excluded_from_skilled_pool_cannot_reflag_it(tmp_path):
    raw = [row(flag=1), row("LR_BASE"), row("LR_SM")]
    old = dict(row("SKILLED_MEAN"), composition="LR_Base,LR_SM")
    client = Client([*raw, old])

    def selected_skills(client, scope):
        frame = skills(client, scope)
        frame.loc[frame.model_short == "GBT", "nse"] = -1.0
        return frame

    result = consume_handoff(
        handoff(tmp_path, raw), "2026-11-18", client, skills_reader=selected_skills
    )
    assert not result["errors"]
    assert client.rows[key_tuple(old)] == old
    assert {r["model_type"] for r in client.writes} == {"Naive Mean"}


def test_season_uses_existing_helper_and_keeps_raw_records(tmp_path):
    raw = [
        row(
            "LR_BASE",
            flag=1,
            horizon="season",
            lead=0,
            issue="2026-04-25",
            start="2026-04-01",
            end="2026-09-30",
        ),
        row(
            "LR_SM",
            horizon="season",
            lead=0,
            issue="2026-04-25",
            start="2026-04-01",
            end="2026-09-30",
            q=14.0,
        ),
    ]
    client = Client(raw)
    result = consume(handoff(tmp_path, raw, reference="2026-05-18"), client, "2026-05-18")
    assert not result["errors"] and result["written"] == 2
    assert all(client.rows[key_tuple(r)] == r for r in raw)
    assert all(r["date"] == "2026-04-25" and r["valid_to"] == "2026-09-30" for r in client.writes)


def test_different_issues_with_same_target_never_mix(tmp_path):
    first = [row(flag=1), row("LR_BASE")]
    second = [dict(r, date="2026-11-15", q=100.0, q50=100.0) for r in first]
    path = handoff(tmp_path, first)
    document = json.loads(path.read_text())
    path = handoff(tmp_path, second)
    document["scopes"].extend(json.loads(path.read_text())["scopes"])
    path.write_text(json.dumps(document))
    client = Client(first + second)
    result = consume(path, client)
    assert not result["errors"]
    assert {r["q"] for r in client.writes if r["date"] == "2026-11-10"} == {10.0}
    assert {r["q"] for r in client.writes if r["date"] == "2026-11-15"} == {100.0}


@pytest.mark.parametrize("lead", [0, 2])
@pytest.mark.parametrize("flag", ["false", "true"])
def test_season_selects_its_lead_skill_pool(tmp_path, monkeypatch, lead, flag):
    monkeypatch.setenv("SAPPHIRE_SKILL_LEAD_AWARE", flag)
    raw = [
        row(
            "LR_BASE",
            flag=1,
            horizon="season",
            lead=lead,
            issue="2026-04-25",
            start="2026-04-01",
            end="2026-09-30",
        ),
        row(
            "LR_SM",
            horizon="season",
            lead=lead,
            issue="2026-04-25",
            start="2026-04-01",
            end="2026-09-30",
            q=14.0,
        ),
    ]
    # API wire periods encode seasonal leads, including when lead-aware is OFF.
    # The lead-1 decoy would produce a different weighted forecast.
    maes = {0: (1.0, 3.0), 1: (1.0, 9.0), 2: (3.0, 1.0)}
    wire_skills = pd.DataFrame(
        [
            dict(
                code="90001",
                model_type=model,
                horizon_in_year=period,
                horizon_value=period,
                n_pairs=100,
                nse=0.9,
                sdivsigma=0.5,
                accuracy=90,
                mae=mae,
                delta=1.0,
            )
            for period, values in maes.items()
            for model, mae in zip(("LR_Base", "LR_SM"), values, strict=True)
        ]
    )

    class SkillClient(Client):
        def read_skill_metrics(self, *, horizon, code, skip, limit):
            assert horizon == "season" and code == "90001"
            return wire_skills.iloc[skip : skip + limit].copy()

    client = SkillClient(raw)
    result = consume_handoff(handoff(tmp_path, raw, reference="2026-05-18"), "2026-05-18", client)
    assert not result["errors"] and result["written"] == 2
    outputs = {r["model_type"]: r for r in client.writes}
    expected = {0: 11.014778325123153, 2: 12.985221674876849}
    assert outputs["Skilled Mean"]["q"] == pytest.approx(expected[lead])
    assert outputs["Naive Mean"]["q"] == pytest.approx(12.0)
    assert all(r["horizon_value"] == lead for r in client.writes)
    assert all(client.rows[key_tuple(r)] == r for r in raw)


def test_season_normalization_uses_configured_cross_year_reference(monkeypatch):
    from src.recovered_long_term import _normalized

    monkeypatch.setenv("SAPPHIRE_SEASON_START_MONTH", "10")
    monkeypatch.setenv("SAPPHIRE_SEASON_END_MONTH", "3")
    raw = row(
        "LR_BASE",
        horizon="season",
        lead=2,
        issue="2026-12-25",
        start="2027-02-01",
        end="2027-03-31",
    )
    normalized = _normalized([raw], identity(raw))
    assert normalized["season_year"].tolist() == [2026]
    assert normalized["season_in_year"].tolist() == [2]
    assert normalized["date"].tolist() == [pd.Timestamp("2026-12-25")]
    assert normalized["valid_from"].tolist() == [pd.Timestamp("2027-02-01")]


def test_recovery_cli_starts_in_fresh_application_process():
    app_dir = Path(__file__).resolve().parents[1]
    env = os.environ.copy()
    env["SAPPHIRE_TEST_ENV"] = "True"
    env.pop("ieasyhydroforecast_env_file_path", None)
    result = subprocess.run(
        [sys.executable, "recover_latest_long_term.py", "--help"],
        cwd=app_dir,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "--forecast-date" in result.stdout
    assert "--handoff" in result.stdout


@pytest.mark.parametrize("horizon", ["month", "quarter", "season"])
@pytest.mark.parametrize("mixed_quantile", [False, True])
def test_nullable_api_quantiles_use_numeric_ensemble_inputs(tmp_path, horizon, mixed_quantile):
    from long_term_recovery_io import FORECAST_FIELDS
    from src import ensemble_calculator
    from src.recovered_long_term import _members, _skills

    raw = [row("LR_BASE", flag=1, horizon=horizon), row("LR_SM", q=14.0, horizon=horizon)]
    for record in raw:
        record.update({field: None for field in FORECAST_FIELDS if field not in {"q", "q50"}})
    if mixed_quantile:
        raw[1]["q10"] = 3.0
    client = Client(raw)
    path = handoff(tmp_path, raw)
    scope = json.loads(path.read_text())["scopes"][0]
    wire_skills = skills(client, scope).rename(columns={"model_short": "model_type"})
    wire_skills["horizon_in_year"] = {"month": 11, "quarter": 4, "season": 0}[horizon]
    wire_skills["crps"] = None
    wire_skills = wire_skills.drop(columns=["month_in_year", "quarter_in_year", "season_in_year"])
    client.read_skill_metrics = lambda **query: wire_skills.copy()
    before = copy.deepcopy(client.rows)
    frame, _, _ = _members(client, scope)
    helper = {
        "month": ensemble_calculator.create_monthly_ensemble_forecasts,
        "quarter": ensemble_calculator.create_quarterly_ensemble_forecasts,
        "season": ensemble_calculator.create_seasonal_ensemble_forecasts,
    }[horizon]
    # Exercise the real helper directly so a nullable-object arithmetic failure
    # retains its traceback rather than becoming a consumer summary error.
    actual = helper(frame, _skills(client, scope))
    expected_frame = frame.copy()
    expected_frame[list(FORECAST_FIELDS)] = expected_frame[list(FORECAST_FIELDS)].astype(float)
    expected = helper(expected_frame, _skills(client, scope))
    pd.testing.assert_frame_equal(actual, expected)
    result = consume_handoff(path, "2026-11-18", client)
    assert result == dict(written=2, unchanged=0, blocked=0, errors=[])
    for output in client.writes:
        assert output["q"] == pytest.approx(12.0)
        assert output["q05"] is None
        assert output["q10"] == (
            3.0
            if mixed_quantile and output["model_type"] == "Naive Mean" and horizon != "quarter"
            else None
        )
        assert output["flag"] == 1
        assert output["date"] == "2026-11-10"
        assert client.rows[key_tuple(output)] == output
    assert all(client.rows[key] == value for key, value in before.items())
    assert consume_handoff(path, "2026-11-18", client) == dict(
        written=0, unchanged=2, blocked=0, errors=[]
    )


class ExactClient(Client):
    def __init__(self, rows):
        super().__init__(rows)
        self.reads = []
        self.lease_held = False

    @contextmanager
    def lease(self):
        assert not self.lease_held
        self.lease_held = True
        try:
            yield
        finally:
            self.lease_held = False

    def read_long_term_forecasts(self, **query):
        assert self.lease_held
        assert query["start_date"] == query["end_date"]
        self.reads.append(query)
        return super().read_long_term_forecasts(**query)

    def write_long_forecasts(self, rows):
        assert self.lease_held
        return super().write_long_forecasts(rows)

    def read_skill_metrics(self, **query):
        assert self.lease_held
        return pd.DataFrame()


@pytest.fixture
def repair_exact(monkeypatch):
    monkeypatch.setenv("SAPPHIRE_TEST_ENV", "false")
    monkeypatch.setenv("SAPPHIRE_API_ENABLED", "true")
    monkeypatch.setenv("LT_FAILED_ISSUE_RECOVERY_ENABLED", "true")

    def run(client, target, plan, *, reference=None, skill_fn=skills, **kwargs):
        issue = dt.date.fromisoformat(reference or target["date"])
        return repair_exact_scope(
            issue,
            identity(target),
            plan,
            client,
            write_lock=client.lease(),
            skills_reader=skill_fn,
            **kwargs,
        )

    return run


def _plan_products(client, target, sources, *, monthly=(), roster=None):
    scope = identity(target)
    if roster is None:
        roster = ExactLongTermSkillRoster(
            scope["horizon_type"], frozenset({scope["code"]}), skills(client, scope)
        )
    return plan_exact_scope_products(
        dt.date.fromisoformat(scope["date"]),
        scope,
        [identity(source) for source in sources],
        client,
        authorized_monthly_sources=[identity(source) for source in monthly],
        skill_roster=roster,
        read_lock=client.lease(),
    )


def test_planned_lt_members_are_the_same_distinct_pools_as_ordinary(repair_exact):
    from src.ensemble_calculator import create_monthly_ensemble_forecasts
    from src.recovered_long_term import _normalized

    raw = [row(), row("LR_BASE", q=14.0), row("LR_SM", q=18.0)]
    other = [dict(record, code="90002", q=99.0) for record in raw]
    client = ExactClient([*raw, *other])
    scope = identity(raw[0])
    target_skills = skills(client, scope)
    target_skills.loc[target_skills["model_short"] == "LR_SM", "nse"] = -0.8
    target_skills["mae"] = [2.0, 6.0, 7.0]
    other_skills = target_skills.assign(code="90002", mae=[50.0, 70.0, 80.0])
    complete_skills = pd.concat([target_skills, other_skills], ignore_index=True)
    roster = ExactLongTermSkillRoster("month", frozenset({"90001", "90002"}), complete_skills)

    planned = _plan_products(client, raw[0], raw, roster=roster)

    assert {
        model: {key["model_type"] for key in members} for model, members in planned.items()
    } == {
        "Naive Mean": {"GBT", "LR_Base", "LR_SM"},
        "Skilled Mean": {"GBT", "LR_Base"},
    }
    assert {query["model"] for query in client.reads} == {"GBT", "LR_Base", "LR_SM"}
    assert all(
        query["code"] == "90001" and query["start_date"] == scope["date"] for query in client.reads
    )
    assert not client.writes

    expected = create_monthly_ensemble_forecasts(
        _normalized([*raw, *other], scope), complete_skills
    )
    expected = expected.loc[expected["code"] == scope["code"]].set_index("model_short")
    result = repair_exact(client, raw[0], planned, skill_fn=lambda *_: roster)
    assert result["status"] == "complete", result
    for written in client.writes:
        ordinary = expected.loc[written["model_type"]]
        assert written["composition"] == ordinary["composition"]
        assert written["q"] == pytest.approx(ordinary["forecasted_discharge"])
    assert all(client.rows[key_tuple(record)] == record for record in other)


def test_planned_quarter_prefers_verified_native_and_uses_complete_other_months(repair_exact):
    native, monthly = quarter_rows()
    shadow = [dict(source, model_type=native["model_type"], q=99.0) for source in monthly]
    client = ExactClient([native, *monthly])
    quarter_plan = _plan_products(client, native, [native], monthly=[*monthly, *shadow])

    assert quarter_plan["GBT"] == tuple(identity(source) for source in monthly)
    for model in ("Naive Mean", "Skilled Mean"):
        assert {key_tuple(key) for key in quarter_plan[model]} == {
            key_tuple(source) for source in [native, *monthly]
        }
    assert {query["model"] for query in client.reads if query["horizon_type"] == "month"} == {"GBT"}
    assert not client.writes
    outcome = repair_exact(
        client, native, quarter_plan, authorized_monthly_sources=[*monthly, *shadow]
    )
    assert outcome["status"] == "complete", outcome
    assert client.rows[key_tuple(native)] == native


@pytest.mark.parametrize("missing", ["native", "triplet", "healthy sibling"])
def test_product_plan_waits_for_every_expected_exact_input(missing):
    native, monthly = quarter_rows()
    sibling = dict(native, model_type="LR_SM")
    shadow = [dict(source, model_type=native["model_type"]) for source in monthly]
    rows = [native, sibling, *monthly, *shadow]
    absent = {"native": native, "triplet": monthly[-1], "healthy sibling": sibling}[missing]
    rows.remove(absent)
    existing = dict(native, model_type="Naive Mean", composition="GBT, LR_Base, LR_SM")
    client = ExactClient([existing, *rows])

    assert _plan_products(client, native, [native, sibling], monthly=[*monthly, *shadow]) is None
    assert not client.writes
    assert client.rows[key_tuple(existing)] == existing
    assert all(query["model"] not in ("Naive Mean", "Skilled Mean") for query in client.reads)
    assert not any(
        query["horizon_type"] == "month" and query["model"] == native["model_type"]
        for query in client.reads
    )


@pytest.mark.parametrize(
    "invalid", ["incomplete triplet", "wrong validity", "unsupported model", "not a quarter"]
)
def test_product_plan_checks_all_authorized_months_before_api_reads(invalid):
    native, monthly = quarter_rows()
    client = ExactClient([native, *monthly])
    if invalid == "incomplete triplet":
        monthly.pop()
    elif invalid == "wrong validity":
        monthly[-1]["valid_to"] = "2026-12-30"
    elif invalid == "not a quarter":
        native["date"] = "2026-08-25"
        monthly = [dict(source, date=native["date"]) for source in monthly]
    else:
        monthly = [dict(source, model_type="TFT") for source in monthly]
    with pytest.raises(ValueError):
        _plan_products(client, native, [native], monthly=monthly)
    assert not client.reads and not client.writes


def test_product_plan_returns_empty_for_single_model_with_no_ordinary_ensemble():
    raw = row()
    client = ExactClient([raw])
    assert _plan_products(client, raw, [raw]) == {}
    assert not client.writes


def test_product_plan_uses_native_season_models_and_the_exact_lead():
    raw = [
        row(
            name,
            horizon="season",
            lead=0,
            issue="2026-10-25",
            start="2026-10-01",
            end="2027-03-31",
        )
        for name in ("LR_BASE", "LR_SM")
    ]
    client = ExactClient(raw)
    planned = _plan_products(client, raw[0], raw)
    assert planned == {model: tuple(map(identity, raw)) for model in ("Naive Mean", "Skilled Mean")}
    assert len(client.reads) == 2
    assert all(
        query["horizon_type"] == "season" and query["horizon_value"] == 0 for query in client.reads
    )
    assert not client.writes


def test_exact_lt_aggregates_accept_healthy_operational_raw_without_writing_old_issue(repair_exact):
    raw = [row(), row("LR_BASE", q=14.0)]
    old = [dict(r, date="2026-11-09", q=99.0) for r in raw]
    client = ExactClient([*raw, *old])
    plan = {
        "Naive Mean": [identity(r) for r in raw],
        "Skilled Mean": [identity(r) for r in raw],
    }

    result = repair_exact(client, raw[0], plan)

    assert result["status"] == "complete", result
    assert set(result["written"]) == {"Naive Mean", "Skilled Mean"}
    assert len(client.writes) == 2
    assert all(record["date"] == "2026-11-10" and record["q"] == 12.0 for record in client.writes)
    assert all(query["start_date"] == "2026-11-10" for query in client.reads)
    assert all(client.rows[key_tuple(r)] == r for r in [*raw, *old])

    replay = repair_exact(client, raw[0], plan)
    assert replay["status"] == "complete"
    assert not replay["written"] and len(replay["healthy"]) == 2
    assert len(client.writes) == 2


def test_exact_lt_skilled_waits_in_place_for_a_full_planned_skill_set(repair_exact):
    raw = [row(), row("LR_BASE", q=14.0)]
    client = ExactClient(raw)
    plan = {
        "Naive Mean": [identity(r) for r in raw],
        "Skilled Mean": [identity(r) for r in raw],
    }

    def one_skill(client, scope):
        return skills(client, scope).loc[lambda df: df["model_short"].eq("GBT")]

    assert repair_exact(client, raw[0], plan, skill_fn=None)["status"] == "pending"
    partial = repair_exact(client, raw[0], plan, skill_fn=one_skill)
    assert partial["status"] == "pending"
    assert partial["written"] == ["Naive Mean"]

    complete = repair_exact(client, raw[0], plan)
    assert complete["status"] == "complete", complete
    assert complete["written"] == ["Skilled Mean"]
    assert complete["healthy"] == ["Naive Mean"]


@pytest.mark.parametrize(
    ("horizon", "period", "start", "end"),
    [
        ("month", 11, "2026-11-01", "2026-11-30"),
        ("quarter", 4, "2026-10-01", "2026-12-31"),
        ("season", 0, "2026-10-01", "2027-03-31"),
    ],
)
@pytest.mark.parametrize("lead_aware", ["true", "false"])
def test_exact_lt_uses_the_operational_skill_roster_for_weights(
    repair_exact, monkeypatch, horizon, period, start, end, lead_aware
):
    from src import ensemble_calculator
    from src.recovered_long_term import _normalized

    monkeypatch.setenv("SAPPHIRE_SKILL_LEAD_AWARE", lead_aware)
    target = [
        row(model, q=value, horizon=horizon, start=start, end=end)
        for model, value in (("LR_BASE", 10.0), ("LR_SM", 14.0))
    ]
    other = [dict(member, code="90002") for member in target]
    client = ExactClient([*target, *other])
    scope = identity(target[0])
    target_skill = pd.DataFrame(
        [
            dict(
                code="90001",
                horizon_type=horizon,
                horizon_value=0,
                horizon_in_year=period,
                model_type=member["model_type"],
                mae=mae,
                n_pairs=100,
                nse=0.9,
                sdivsigma=0.5,
                accuracy=90,
                delta=1,
            )
            for member, mae in zip(target, (1.0, 9.0), strict=True)
        ]
    )
    other_skill = target_skill.assign(
        code="90002",
        mae=[400.0, 800.0],
        # The other station's different period still contributes to the global epsilon.
        horizon_in_year=period + 1 if horizon == "season" else period - 1,
    )
    queried = []

    def read_skills(*, horizon, code, skip, limit):
        assert client.lease_held
        queried.append((horizon, code))
        frame = {"90001": target_skill, "90002": other_skill}[code]
        return frame.iloc[skip : skip + limit].copy()

    def read_roster(client, scope):
        return read_exact_skill_roster(client, scope, station_codes=["90001", "90002"])

    client.read_skill_metrics = read_skills
    helper = {
        "month": ensemble_calculator.create_monthly_ensemble_forecasts,
        "quarter": ensemble_calculator.create_quarterly_ensemble_forecasts,
        "season": ensemble_calculator.create_seasonal_ensemble_forecasts,
    }[horizon]

    def ordinary_point(skill):
        forecasts = _normalized([*target, *other], scope)
        metrics = skill.rename(
            columns={"model_type": "model_short", "horizon_in_year": f"{horizon}_in_year"}
        )
        joint = helper(forecasts, metrics)
        return joint.loc[
            joint["code"].eq("90001") & joint["model_short"].eq("Skilled Mean"),
            "forecasted_discharge",
        ].item()

    expected = ordinary_point(pd.concat([target_skill, other_skill], ignore_index=True))
    assert expected != pytest.approx(ordinary_point(target_skill))
    result = repair_exact(
        client, target[0], {"Skilled Mean": [identity(r) for r in target]}, skill_fn=read_roster
    )

    assert result["written"] == ["Skilled Mean"], result
    assert client.writes[0]["q"] == pytest.approx(expected)
    assert client.writes[0]["code"] == "90001"
    assert all(query["code"] == "90001" for query in client.reads)
    assert queried == [(horizon, "90001"), (horizon, "90002")]
    assert all(client.rows[key_tuple(member)] == member for member in other)


@pytest.mark.parametrize(
    "alteration", ["horizon", "target omitted", "extra station", "wrong period", "wrong lead"]
)
def test_exact_lt_skill_roster_does_not_authorize_other_context(repair_exact, alteration):
    raw = [row(), row("LR_BASE", q=14.0)]
    client = ExactClient(raw)

    def read_roster(client, scope):
        frame = skills(client, scope)
        horizon = "quarter" if alteration == "horizon" else "month"
        roster = {"90002"} if alteration == "target omitted" else {"90001"}
        if alteration == "extra station":
            frame.loc[0, "code"] = "90003"
        if alteration == "wrong period":
            frame["month_in_year"] = 10
        if alteration == "wrong lead":
            frame["horizon_value"] = 1
        return ExactLongTermSkillRoster(horizon, frozenset(roster), frame)

    result = repair_exact(
        client, raw[0], {"Skilled Mean": [identity(r) for r in raw]}, skill_fn=read_roster
    )
    expected_status = "pending" if alteration in ("wrong period", "wrong lead") else "error"
    assert result["status"] == expected_status, result
    assert not client.writes


def test_exact_lt_new_ensembles_wait_for_all_planned_raw_models(repair_exact):
    raw = [row(), row("LR_BASE"), row("LR_SM")]
    client = ExactClient(raw[:2])
    plan = {"Naive Mean": [identity(r) for r in raw]}
    result = repair_exact(client, raw[0], plan)
    assert result["status"] == "pending"
    assert result["pending"] == {"Naive Mean": "incomplete planned raw inputs"}
    assert not client.writes
    client.rows[key_tuple(raw[-1])] = raw[-1]
    ready = repair_exact(client, raw[0], plan)
    assert ready["status"] == "complete", ready
    assert len(ready["written"]) == 1


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("date", "2026-11-09"),
        ("valid_to", "2026-11-29"),
        ("code", "90002"),
        ("horizon_value", 1),
        ("horizon_type", "quarter"),
        ("model_type", "Skilled Mean"),
    ],
)
def test_exact_lt_rejects_sources_that_escape_requested_identity(repair_exact, field, value):
    raw = [row(), row("LR_BASE")]
    client = ExactClient(raw)
    sources = [identity(raw[0]), {**identity(raw[1]), field: value}]
    with pytest.raises(ValueError):
        repair_exact(client, raw[0], {"Naive Mean": sources})
    assert not client.reads and not client.writes


def test_exact_lt_rejects_destination_from_another_issue_before_io(repair_exact):
    raw = [row(), row("LR_BASE")]
    client = ExactClient(raw)
    with pytest.raises(ValueError, match="requested issue"):
        repair_exact(
            client, raw[0], {"Naive Mean": [identity(r) for r in raw]}, reference="2026-12-10"
        )
    assert not client.reads and not client.writes


def test_exact_lt_preserves_existing_healthy_ensemble_even_with_different_membership(repair_exact):
    raw = [row(), row("LR_BASE")]
    old = dict(row("NAIVE_MEAN", q=99.0), composition="GBT, LR_BASE, LR_SM")
    client = ExactClient([*raw, old])

    result = repair_exact(client, raw[0], {"Naive Mean": [identity(r) for r in raw]})

    assert result["status"] == "pending"
    assert not client.writes
    assert client.rows[key_tuple(old)] == old


def test_exact_lt_failed_empty_ensemble_only_replaced_with_explicit_approval(repair_exact):
    raw = [row(), row("LR_BASE")]
    empty = identity(row("NAIVE_MEAN")) | {"flag": 2, "q_obs": 8.0}
    client = ExactClient([*raw, empty])
    plan = {"Naive Mean": [identity(r) for r in raw]}

    assert repair_exact(client, raw[0], plan)["status"] == "pending"
    assert not client.writes

    result = repair_exact(client, raw[0], plan, approved_empty_models=["Naive Mean"])
    assert result["status"] == "complete", result
    assert len(client.writes) == 1
    assert client.writes[0]["q_obs"] == 8.0


def test_exact_quarter_requires_separately_authorized_same_issue_month_triplet(repair_exact):
    native, monthly = quarter_rows()
    native["flag"] = 0
    for member in monthly:
        member["flag"] = 0
    monthly_keys = [identity(r) for r in monthly]
    plan = {"Naive Mean": [identity(native), *monthly_keys], "GBT": monthly_keys}
    client = ExactClient([native, *monthly[:2]])

    with pytest.raises(ValueError, match="separate"):
        repair_exact(client, native, plan)
    assert not client.reads

    unfilled = repair_exact(client, native, plan, authorized_monthly_sources=monthly_keys)
    assert unfilled["status"] == "pending", unfilled
    assert not client.writes

    client.rows[key_tuple(monthly[-1])] = monthly[-1]
    result = repair_exact(client, native, plan, authorized_monthly_sources=monthly_keys)
    assert result["status"] == "complete", result
    assert set(result["written"]) == {"Naive Mean", "GBT"}
    assert len(client.writes) == 2
    assert all(r["date"] == native["date"] and r["valid_to"] == "2026-12-31" for r in client.writes)


def test_exact_lt_season_uses_only_explicit_native_members(repair_exact):
    raw = [
        row(
            model,
            horizon="season",
            lead=0,
            issue="2026-04-25",
            start="2026-04-01",
            end="2026-09-30",
            q=value,
        )
        for model, value in (("LR_BASE", 10.0), ("LR_SM", 14.0))
    ]
    client = ExactClient(raw)
    result = repair_exact(client, raw[0], {"Naive Mean": [identity(r) for r in raw]})
    assert result["status"] == "complete", result
    assert len(client.writes) == 1
    assert client.writes[0]["q"] == 12.0
    assert client.writes[0]["valid_to"] == "2026-09-30"
