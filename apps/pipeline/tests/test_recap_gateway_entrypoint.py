"""Exercise the staged host launcher without Docker, mail, or live services."""

import json
import os
import subprocess
from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pipeline_docker as pipeline
import pytest
from luigi.execution_summary import LuigiStatusCode
from recap_weather_state import (
    DEFAULT_WEATHER_API_URL,
    RecapWeatherState,
    WeatherGeneration,
    api_weather_backend,
    csv_weather_backend,
)

ROOT = Path(__file__).resolve().parents[3]
ISSUE = "2026-12-10"
FIRST = "2026-12-09"
LAST = "2026-12-20"
ARGS = ["--issue-date", ISSUE, "--first-day", FIRST, "--last-day", LAST, "--streams", "weather"]


def _launcher(tmp_path, monkeypatch):
    bin_dir = tmp_path / "bin"
    utils_dir = bin_dir / "utils"
    utils_dir.mkdir(parents=True)
    script = bin_dir / "run_preprocessing_gateway.sh"
    script.write_text((ROOT / "bin" / script.name).read_text())
    (utils_dir / "common_functions.sh").write_text(
        'read_configuration() { source "$1"; }\n'
        "establish_ssh_tunnel() { echo tunnel >> events; }\n"
        "pull_docker_images() { echo pull >> events; }\n"
        "cleanup_preprocessing_containers() { echo broad-cleanup >> events; }\n"
        "print_banner() { :; }\n"
    )
    stubs = tmp_path / "stubs"
    stubs.mkdir()
    docker = stubs / "docker"
    docker.write_text(
        """#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
args = sys.argv[1:]
with open('calls', 'a') as stream:
    stream.write(json.dumps(args) + '\\n')
if 'ps' in args:
    print('fake-daemon')
elif args[0] == 'inspect':
    print('true')
elif 'run' in args:
    mount = args[args.index('-v') + 1].split(':')[0]
    Path('observed-config').write_text(Path(mount).read_text())
    sys.exit(int(os.getenv('FAKE_COMPOSE_STATUS', '0')))
"""
    )
    docker.chmod(0o755)
    curl = stubs / "curl"
    curl.write_text("#!/bin/bash\nexit 0\n")
    curl.chmod(0o755)
    monkeypatch.setenv("PATH", f"{stubs}{os.pathsep}{os.environ['PATH']}")
    return script


@pytest.mark.parametrize(("container_status", "expected"), [(0, 0), (75, 75), (8, 1)])
def test_host_staging_uses_exact_request_and_private_luigi_config(
    tmp_path, monkeypatch, container_status, expected
):
    script = _launcher(tmp_path, monkeypatch)
    configuration = tmp_path / "configuration with spaces"
    configuration.write_text("ieasyhydroforecast_organization=' kghm '\nSAPPHIRE_DG_PROVIDER=''\n")
    shared = tmp_path / "temp_luigi.cfg"
    shared.write_text("owned by another worker")
    monkeypatch.setenv("FAKE_COMPOSE_STATUS", str(container_status))

    paths = []
    for attempt in ("morning-1", "late-2"):
        result = subprocess.run(
            [
                "bash",
                str(script),
                str(configuration),
                "--stage-recap",
                *ARGS,
                "--attempt-id",
                attempt,
            ],
            cwd=tmp_path,
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert result.returncode == expected, result.stderr
        call = json.loads((tmp_path / "calls").read_text().splitlines()[-1])
        assert call[:5] == ["compose", "-f", "bin/docker-compose-luigi.yml", "run", "--no-deps"]
        assert "LUIGI_CONFIG_PATH=/app/recap-luigi.cfg" in call
        assert call[-len(ARGS) - 2 :] == [*ARGS, "--attempt-id", attempt]
        mount = call[call.index("-v") + 1]
        assert mount.endswith(":/app/recap-luigi.cfg:ro")
        paths.append(mount.split(":")[0])
        assert not Path(paths[-1]).exists()
        config = (tmp_path / "observed-config").read_text()
        assert "send_failure_email = false" in config and "format = none" in config

    assert paths[0] != paths[1]
    assert shared.read_text() == "owned by another worker"
    assert not (tmp_path / "events").exists()
    assert len((tmp_path / "calls").read_text().splitlines()) == 2


def test_legacy_stage_refusal_preserves_default_gateway_status(tmp_path, monkeypatch):
    script = _launcher(tmp_path, monkeypatch)
    configuration = tmp_path / "legacy-env"
    configuration.write_text(
        "ieasyhydroforecast_organization=kghm\nSAPPHIRE_DG_PROVIDER=' LEGACY '\n"
    )
    staged = subprocess.run(
        [
            "bash",
            str(script),
            str(configuration),
            "--stage-recap",
            *ARGS,
            "--attempt-id",
            "wrong-provider",
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert staged.returncode == 2
    assert not (tmp_path / "calls").exists()

    monkeypatch.setenv("FAKE_COMPOSE_STATUS", "8")
    regular = subprocess.run(
        ["bash", str(script), str(configuration)],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert regular.returncode == 8
    call = json.loads((tmp_path / "calls").read_text().splitlines()[-1])
    assert call[-1] == "preprocessing-gateway"
    assert "LUIGI_CONFIG_PATH=/app/luigi.cfg" in call
    assert (tmp_path / "events").read_text().splitlines() == ["tunnel", "pull", "broad-cleanup"]


@pytest.fixture
def mounted(tmp_path, monkeypatch):
    monkeypatch.setenv("ieasyforecast_intermediate_data_path", str(tmp_path))
    monkeypatch.setenv("SAPPHIRE_DG_PROVIDER", "recap")
    monkeypatch.setenv("SAPPHIRE_API_ENABLED", "true")
    monkeypatch.setenv("SAPPHIRE_API_URL", DEFAULT_WEATHER_API_URL)
    monkeypatch.setattr(
        pipeline.DockerTaskBase,
        "send_failure_notification",
        Mock(side_effect=AssertionError("Staged tasks must not send mail")),
    )
    return tmp_path


@pytest.mark.parametrize(("child_status", "expected"), [(0, 0), (75, 75), (76, 1)])
@pytest.mark.parametrize("storage", ["api", "csv"])
def test_local_luigi_staging_exits_from_verified_receipt(
    mounted, monkeypatch, child_status, expected, storage
):
    state = RecapWeatherState(mounted)
    if storage == "csv":
        monkeypatch.setenv("SAPPHIRE_API_ENABLED", "false")
        monkeypatch.setenv("ieasyhydroforecast_OUTPUT_PATH_CM", "verified_control")
        backend = csv_weather_backend(mounted, mounted / "verified_control")
    else:
        backend = api_weather_backend(DEFAULT_WEATHER_API_URL)
    if child_status == 0:
        generation = WeatherGeneration(
            date.fromisoformat(ISSUE),
            datetime(2026, 12, 10, tzinfo=UTC),
            date.fromisoformat(FIRST),
            date.fromisoformat(LAST),
            frozenset({"weather"}),
            f"{backend}.selected",
        )
        with state.writer() as writer:
            writer.begin(generation)
            writer.publish(generation)
    child = Mock(return_value=("synthetic-container", child_status, ""))
    monkeypatch.setattr(pipeline.RecapWeatherPublicationAttempt, "run_docker_container", child)

    args = [*ARGS, "--attempt-id", "first-attempt"]
    assert pipeline.run_staged_recap_weather(args) == expected
    assert pipeline.run_staged_recap_weather(args) == 1
    child.assert_called_once()
    receipt = mounted / "recap_weather" / "attempts" / ISSUE / "first-attempt.json"
    data = json.loads(receipt.read_text())
    assert data["status"] == ("READY" if expected == 0 else "DEFERRED")
    assert data["backend_identity"] == backend
    assert data.get("snow_failed", False) is (child_status == 76)


@pytest.mark.parametrize(
    "bad_outcome", ["luigi-failed", "no-receipt", "wrong-scope", "stale-ready", "wrong-backend"]
)
def test_staging_does_not_infer_ready_from_schedule_or_past_receipts(
    mounted, monkeypatch, bad_outcome
):
    wrong_backend = api_weather_backend("http://another-route.invalid")
    if bad_outcome == "wrong-backend":
        state = RecapWeatherState(mounted)
        generation = WeatherGeneration(
            date.fromisoformat(ISSUE),
            datetime(2026, 12, 10, tzinfo=UTC),
            date.fromisoformat(FIRST),
            date.fromisoformat(LAST),
            frozenset({"weather"}),
            f"{wrong_backend}.wrong-deployment",
        )
        with state.writer() as writer:
            writer.begin(generation)
            writer.publish(generation)

    def build(tasks, **kwargs):
        (attempt,) = tasks
        if bad_outcome == "luigi-failed":
            return SimpleNamespace(status=LuigiStatusCode.FAILED)
        status = "READY" if bad_outcome in ("stale-ready", "wrong-backend") else "DEFERRED"
        if bad_outcome != "no-receipt":
            receipt = {
                **attempt._scope(),
                "status": status,
                "generation": "stale" if status == "READY" else None,
            }
            if bad_outcome == "wrong-scope":
                receipt["issue_date"] = FIRST
            if bad_outcome == "wrong-backend":
                receipt["generation"] = f"{wrong_backend}.wrong-deployment"
            with attempt.output().open("w") as stream:
                json.dump(receipt, stream)
        return SimpleNamespace(status=LuigiStatusCode.SUCCESS)

    monkeypatch.setattr(pipeline.luigi, "build", build)
    assert pipeline.run_staged_recap_weather([*ARGS, "--attempt-id", "fake-attempt"]) == 1
