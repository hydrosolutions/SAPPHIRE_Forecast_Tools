#!/usr/bin/env bash

# =============================================================================
# SAPPHIRE Docker Smoke Tests (Stage 2a)
# =============================================================================
#
# Builds Docker images and runs import smoke tests locally, mirroring what CI
# does in build_test.yml. Gives faster feedback before pushing.
#
# Usage:
#   bash apps/run_docker_tests.sh                    # Build all + smoke test all
#   bash apps/run_docker_tests.sh --skip-ml          # Skip ML (saves ~10 min)
#   bash apps/run_docker_tests.sh --build-only       # Build only, no smoke tests
#   bash apps/run_docker_tests.sh --skip-build       # Smoke test existing images
#   bash apps/run_docker_tests.sh preprunoff         # Single target
#   bash apps/run_docker_tests.sh preprunoff linreg  # Multiple targets
#
# Flags:
#   --build-only                  Build images, skip smoke tests
#   --skip-build                  Smoke test existing images, skip builds
#   --skip-ml                     Exclude machine_learning (huge image, ~10+ min build)
#   --skip-lt                     Exclude long_term_forecasting (huge image, ~10+ min build)
#   --with-integration <env_path> Run pipeline integration tests after smoke tests
#   --help                        Print usage
#
# Prerequisites:
#   - Docker daemon running
#   - Run from repository root (parent of apps/)
# =============================================================================

set -euo pipefail

# ---------------------------------------------------------------------------
# Colors
# ---------------------------------------------------------------------------
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
BOLD='\033[1m'
NC='\033[0m'

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

IMAGE_TAG="local-test"
BASE_IMAGE="mabesa/sapphire-pythonbaseimage"

# Tracking arrays
BUILD_PASSED=()
BUILD_FAILED=()
BUILD_SKIPPED=()
SMOKE_PASSED=()
SMOKE_FAILED=()
SMOKE_SKIPPED=()
INTEGRATION_PASSED=()
INTEGRATION_FAILED=()

# Flags
BUILD_ONLY=false
SKIP_BUILD=false
SKIP_ML=false
SKIP_LT=false
WITH_INTEGRATION=false
INTEGRATION_ENV_PATH=""

# Timing
SCRIPT_START=0

# ---------------------------------------------------------------------------
# Image registry
# ---------------------------------------------------------------------------
# Each target: KEY|IMAGE_NAME|DOCKERFILE|SMOKE_CMD|VENV_PREFIX
#
# SMOKE_CMD is a Python expression run inside the container. For the base
# image, smoke tests use shell commands instead.
#
# VENV_PREFIX is the path to .venv/bin/python relative to the container's
# WORKDIR. Most modules set WORKDIR to /app/apps/<module>, so the prefix
# is empty (just ".venv/bin/python"). Pipeline keeps WORKDIR as /app.

TARGETS=(
    "base|mabesa/sapphire-pythonbaseimage|apps/docker_base_image/Dockerfile||"
    "pipeline|mabesa/sapphire-pipeline|apps/pipeline/Dockerfile|import luigi; import docker; import yaml; import requests; import tenacity|apps/pipeline/"
    "preprunoff|mabesa/sapphire-preprunoff|apps/preprocessing_runoff/Dockerfile|import preprocessing_runoff|"
    "prepgateway|mabesa/sapphire-prepgateway|apps/preprocessing_gateway/Dockerfile|import pandas; import numpy; import scipy; import sklearn; import luigi; import recap_client; import sapphire_dg_client|"
    "linreg|mabesa/sapphire-linreg|apps/linear_regression/Dockerfile|import pandas; import numpy; import docker; from ieasyhydro_sdk.sdk import IEasyHydroSDK|"
    "ml|mabesa/sapphire-ml|apps/machine_learning/Dockerfile|import torch; import darts; import pytorch_lightning; import pandas; import numpy|"
    "ltforecast|mabesa/sapphire-lt-forecasting|apps/long_term_forecasting/Dockerfile|import torch; import catboost; import lightgbm; import xgboost; import sapphire_api_client; from ieasyhydro_sdk.sdk import IEasyHydroSDK; import pandas; import numpy||"
    "dashboard|mabesa/sapphire-dashboard|apps/forecast_dashboard/Dockerfile|import panel; import holoviews; import bokeh; import pandas; import numpy|"
    "postprocessing|mabesa/sapphire-postprocessing|apps/postprocessing_forecasts/Dockerfile|import pandas; import numpy; import openpyxl|"
)

# ---------------------------------------------------------------------------
# Utility functions
# ---------------------------------------------------------------------------

log() {
    local level="$1"
    shift
    local msg="$*"
    local ts
    ts="$(date '+%H:%M:%S')"

    case "$level" in
        INFO)  echo -e "${BLUE}[${ts}] ${msg}${NC}" ;;
        OK)    echo -e "${GREEN}[${ts}] ${msg}${NC}" ;;
        WARN)  echo -e "${YELLOW}[${ts}] ${msg}${NC}" ;;
        ERROR) echo -e "${RED}[${ts}] ${msg}${NC}" ;;
        *)     echo "[${ts}] ${msg}" ;;
    esac
}

banner() {
    local msg="$1"
    echo ""
    echo -e "${BOLD}========================================${NC}"
    echo -e "${BOLD} ${msg}${NC}"
    echo -e "${BOLD}========================================${NC}"
}

get_timestamp() {
    date +%s
}

format_duration() {
    local seconds=$1
    if (( seconds >= 3600 )); then
        printf "%dh %dm %ds" $((seconds/3600)) $((seconds%3600/60)) $((seconds%60))
    elif (( seconds >= 60 )); then
        printf "%dm %ds" $((seconds/60)) $((seconds%60))
    else
        printf "%ds" "$seconds"
    fi
}

# Parse a target entry: KEY|IMAGE|DOCKERFILE|SMOKE_CMD|VENV_PREFIX|PLATFORM
target_key()          { echo "$1" | cut -d'|' -f1; }
target_image()        { echo "$1" | cut -d'|' -f2; }
target_dockerfile()   { echo "$1" | cut -d'|' -f3; }
target_smoke_cmd()    { echo "$1" | cut -d'|' -f4; }
target_venv_prefix()  { echo "$1" | cut -d'|' -f5; }
target_platform()     { echo "$1" | cut -d'|' -f6; }

# ---------------------------------------------------------------------------
# Precondition checks
# ---------------------------------------------------------------------------

check_docker() {
    if ! docker info >/dev/null 2>&1; then
        log ERROR "Docker daemon is not running. Start Docker and try again."
        exit 1
    fi
    log OK "Docker daemon is running"
}

check_repo_root() {
    if [ ! -f "apps/docker_base_image/Dockerfile" ]; then
        log ERROR "Must run from the repository root (parent of apps/)."
        log ERROR "  Expected: apps/docker_base_image/Dockerfile"
        exit 1
    fi
    log OK "Repository root detected"
}

# ---------------------------------------------------------------------------
# Build functions
# ---------------------------------------------------------------------------

build_image() {
    local key="$1"
    local image="$2"
    local dockerfile="$3"
    local platform="${4:-}"
    local start elapsed
    local build_log

    build_log=$(mktemp)

    log INFO "Building ${key} (${image}:${IMAGE_TAG}) ..."
    start=$(get_timestamp)

    # Some targets require a specific platform (e.g. linux/amd64) because
    # their dependencies lack native wheels for the local architecture.
    local platform_flag=()
    if [ -n "$platform" ]; then
        platform_flag=(--platform "$platform")
        log INFO "  Using platform: ${platform}"
    fi

    # Child images use FROM mabesa/sapphire-pythonbaseimage:latest.
    # BuildKit may resolve that against the registry manifest (which may
    # lack the local platform, e.g. arm64).  --build-context overrides the
    # FROM reference to point at our locally-built base image instead.
    # When a cross-platform build is requested, skip --build-context so
    # Docker pulls the correct architecture from the registry.
    local build_ctx_flag=()
    if [ "$key" != "base" ] && [ -z "$platform" ]; then
        build_ctx_flag=(--build-context
            "${BASE_IMAGE}:latest=docker-image://${BASE_IMAGE}:${IMAGE_TAG}")
    fi

    local secret_flag=()
    if [ "$key" = "prepgateway" ] && [ -n "${RECAP_GITHUB_TOKEN:-}" ]; then
        secret_flag=(--secret id=recap_github_token,env=RECAP_GITHUB_TOKEN)
    fi

    if DOCKER_BUILDKIT=1 docker build \
        "${build_ctx_flag[@]}" \
        "${platform_flag[@]}" \
        "${secret_flag[@]}" \
        -t "${image}:${IMAGE_TAG}" \
        -f "${dockerfile}" . \
        >"$build_log" 2>&1; then
        elapsed=$(( $(get_timestamp) - start ))
        log OK "Built ${key} in $(format_duration $elapsed)"
        BUILD_PASSED+=("${key}")
        rm -f "$build_log"
        return 0
    else
        elapsed=$(( $(get_timestamp) - start ))
        log ERROR "FAILED to build ${key} after $(format_duration $elapsed)"
        log ERROR "Last 15 lines of build output:"
        tail -15 "$build_log" | while IFS= read -r line; do
            echo -e "  ${RED}${line}${NC}"
        done
        rm -f "$build_log"
        BUILD_FAILED+=("${key}")
        return 1
    fi
}

# ---------------------------------------------------------------------------
# Smoke test functions
# ---------------------------------------------------------------------------

smoke_test_base() {
    local image="$1"
    local tag="${IMAGE_TAG}"
    local ok=true

    log INFO "Smoke testing base image..."

    # Python version
    if docker run --rm "${image}:${tag}" python --version >/dev/null 2>&1; then
        log OK "  python --version: OK"
    else
        log ERROR "  python --version: FAILED"
        ok=false
    fi

    # uv version
    if docker run --rm "${image}:${tag}" uv --version >/dev/null 2>&1; then
        log OK "  uv --version: OK"
    else
        log ERROR "  uv --version: FAILED"
        ok=false
    fi

    if [ "$ok" = true ]; then
        SMOKE_PASSED+=("base")
        return 0
    else
        SMOKE_FAILED+=("base")
        return 1
    fi
}

smoke_test_module() {
    local key="$1"
    local image="$2"
    local smoke_cmd="$3"
    local venv_prefix="$4"
    local tag="${IMAGE_TAG}"
    local python_bin="${venv_prefix}.venv/bin/python"
    local ok=true

    log INFO "Smoke testing ${key}..."

    # uv version
    if docker run --rm "${image}:${tag}" uv --version >/dev/null 2>&1; then
        log OK "  uv --version: OK"
    else
        log ERROR "  uv --version: FAILED"
        ok=false
    fi

    # Modules install packages into a uv-managed .venv, so we must run
    # the venv Python (bare `python` would miss venv packages).
    if docker run --rm "${image}:${tag}" "${python_bin}" -c "${smoke_cmd}" >/dev/null 2>&1; then
        log OK "  ${key}: imports OK"
    else
        log ERROR "  ${key}: import smoke test FAILED"
        log ERROR "  Rerun with: docker run --rm ${image}:${tag} ${python_bin} -c \"${smoke_cmd}\""
        ok=false
    fi

    if [ "$ok" = true ]; then
        SMOKE_PASSED+=("${key}")
        return 0
    else
        SMOKE_FAILED+=("${key}")
        return 1
    fi
}

# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------

print_summary() {
    local total_elapsed=$(( $(get_timestamp) - SCRIPT_START ))

    banner "DOCKER SMOKE TEST SUMMARY"

    # Build results
    if [ "$SKIP_BUILD" = false ]; then
        echo ""
        echo -e "${BOLD}Build Results:${NC}"
        for t in "${BUILD_PASSED[@]+"${BUILD_PASSED[@]}"}"; do
            echo -e "  ${GREEN}PASS${NC}  ${t}"
        done
        for t in "${BUILD_FAILED[@]+"${BUILD_FAILED[@]}"}"; do
            echo -e "  ${RED}FAIL${NC}  ${t}"
        done
        for t in "${BUILD_SKIPPED[@]+"${BUILD_SKIPPED[@]}"}"; do
            echo -e "  ${YELLOW}SKIP${NC}  ${t}"
        done
    fi

    # Smoke test results
    if [ "$BUILD_ONLY" = false ]; then
        echo ""
        echo -e "${BOLD}Smoke Test Results:${NC}"
        for t in "${SMOKE_PASSED[@]+"${SMOKE_PASSED[@]}"}"; do
            echo -e "  ${GREEN}PASS${NC}  ${t}"
        done
        for t in "${SMOKE_FAILED[@]+"${SMOKE_FAILED[@]}"}"; do
            echo -e "  ${RED}FAIL${NC}  ${t}"
        done
        for t in "${SMOKE_SKIPPED[@]+"${SMOKE_SKIPPED[@]}"}"; do
            echo -e "  ${YELLOW}SKIP${NC}  ${t}"
        done
    fi

    # Integration results
    if [ "$WITH_INTEGRATION" = true ]; then
        echo ""
        echo -e "${BOLD}Integration Results:${NC}"
        for t in "${INTEGRATION_PASSED[@]+"${INTEGRATION_PASSED[@]}"}"; do
            echo -e "  ${GREEN}PASS${NC}  ${t}"
        done
        for t in "${INTEGRATION_FAILED[@]+"${INTEGRATION_FAILED[@]}"}"; do
            echo -e "  ${RED}FAIL${NC}  ${t}"
        done
    fi

    # Totals
    echo ""
    local build_pass=${#BUILD_PASSED[@]}
    local build_fail=${#BUILD_FAILED[@]}
    local build_skip=${#BUILD_SKIPPED[@]}
    local smoke_pass=${#SMOKE_PASSED[@]}
    local smoke_fail=${#SMOKE_FAILED[@]}
    local smoke_skip=${#SMOKE_SKIPPED[@]}
    local integ_pass=${#INTEGRATION_PASSED[@]}
    local integ_fail=${#INTEGRATION_FAILED[@]}

    if [ "$SKIP_BUILD" = false ]; then
        echo -e "Builds:       ${GREEN}${build_pass} passed${NC}, ${RED}${build_fail} failed${NC}, ${YELLOW}${build_skip} skipped${NC}"
    fi
    if [ "$BUILD_ONLY" = false ]; then
        echo -e "Smokes:       ${GREEN}${smoke_pass} passed${NC}, ${RED}${smoke_fail} failed${NC}, ${YELLOW}${smoke_skip} skipped${NC}"
    fi
    if [ "$WITH_INTEGRATION" = true ]; then
        echo -e "Integration:  ${GREEN}${integ_pass} passed${NC}, ${RED}${integ_fail} failed${NC}"
    fi

    echo -e "Time:         $(format_duration $total_elapsed)"
    echo ""

    # Exit code
    if [ "$build_fail" -gt 0 ] || [ "$smoke_fail" -gt 0 ] || [ "$integ_fail" -gt 0 ]; then
        return 1
    fi
    return 0
}

# ---------------------------------------------------------------------------
# Usage
# ---------------------------------------------------------------------------

print_usage() {
    cat <<'USAGE'
Usage: bash apps/run_docker_tests.sh [FLAGS] [TARGETS...]

Build Docker images and run import smoke tests locally.

Targets (default: all):
  base            Python base image
  pipeline        Luigi pipeline orchestrator
  preprunoff      Preprocessing runoff
  prepgateway     Preprocessing gateway
  linreg          Linear regression
  ml              Machine learning (large, ~10+ min)
  ltforecast      Long-term forecasting (large, ~10+ min)
  dashboard       Forecast dashboard
  postprocessing  Postprocessing forecasts

Flags:
  --build-only                  Build images, skip smoke tests
  --skip-build                  Smoke test existing images, skip builds
  --skip-ml                     Exclude machine_learning target
  --skip-lt                     Exclude long_term_forecasting target
  --with-integration <env_path> Run pipeline integration tests after smoke tests
  --help                        Show this help message

Examples:
  bash apps/run_docker_tests.sh                    # Build all + smoke test all
  bash apps/run_docker_tests.sh --skip-ml          # Skip ML (saves time)
  bash apps/run_docker_tests.sh --build-only       # Build only
  bash apps/run_docker_tests.sh --skip-build       # Test existing images
  bash apps/run_docker_tests.sh preprunoff         # Single module
  bash apps/run_docker_tests.sh preprunoff linreg  # Multiple modules
  bash apps/run_docker_tests.sh ltforecast --with-integration /path/.env  # With integration
USAGE
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

main() {
    local selected_targets=()

    # Parse arguments
    while [ $# -gt 0 ]; do
        case "$1" in
            --build-only)  BUILD_ONLY=true ;;
            --skip-build)  SKIP_BUILD=true ;;
            --skip-ml)     SKIP_ML=true ;;
            --skip-lt)     SKIP_LT=true ;;
            --with-integration)
                WITH_INTEGRATION=true
                shift
                if [ $# -eq 0 ]; then
                    log ERROR "--with-integration requires an <env_path> argument"
                    exit 1
                fi
                INTEGRATION_ENV_PATH="$1"
                if [ ! -f "$INTEGRATION_ENV_PATH" ]; then
                    log ERROR "Integration env file not found: $INTEGRATION_ENV_PATH"
                    exit 1
                fi
                ;;
            --help|-h)     print_usage; exit 0 ;;
            -*)
                echo "Unknown flag: $1"
                print_usage
                exit 1
                ;;
            *)  selected_targets+=("$1") ;;
        esac
        shift
    done

    # Validate flag combination
    if [ "$BUILD_ONLY" = true ] && [ "$SKIP_BUILD" = true ]; then
        log ERROR "--build-only and --skip-build are mutually exclusive."
        exit 1
    fi

    SCRIPT_START=$(get_timestamp)

    banner "SAPPHIRE Docker Smoke Tests"

    # Precondition checks
    check_docker
    check_repo_root

    # Resolve which targets to run
    local targets_to_run=()
    if [ ${#selected_targets[@]} -eq 0 ]; then
        # All targets
        for entry in "${TARGETS[@]}"; do
            local key
            key=$(target_key "$entry")
            if [ "$SKIP_ML" = true ] && [ "$key" = "ml" ]; then
                log WARN "Skipping ml (--skip-ml)"
                BUILD_SKIPPED+=("ml")
                SMOKE_SKIPPED+=("ml")
                continue
            fi
            if [ "$SKIP_LT" = true ] && [ "$key" = "ltforecast" ]; then
                log WARN "Skipping ltforecast (--skip-lt)"
                BUILD_SKIPPED+=("ltforecast")
                SMOKE_SKIPPED+=("ltforecast")
                continue
            fi
            targets_to_run+=("$entry")
        done
    else
        # Selected targets only
        for sel in "${selected_targets[@]}"; do
            local found=false
            for entry in "${TARGETS[@]}"; do
                if [ "$(target_key "$entry")" = "$sel" ]; then
                    if [ "$SKIP_ML" = true ] && [ "$sel" = "ml" ]; then
                        log WARN "Skipping ml (--skip-ml)"
                        BUILD_SKIPPED+=("ml")
                        SMOKE_SKIPPED+=("ml")
                    elif [ "$SKIP_LT" = true ] && [ "$sel" = "ltforecast" ]; then
                        log WARN "Skipping ltforecast (--skip-lt)"
                        BUILD_SKIPPED+=("ltforecast")
                        SMOKE_SKIPPED+=("ltforecast")
                    else
                        targets_to_run+=("$entry")
                    fi
                    found=true
                    break
                fi
            done
            if [ "$found" = false ]; then
                log ERROR "Unknown target: ${sel}"
                echo "Valid targets: base pipeline preprunoff prepgateway linreg ml ltforecast dashboard postprocessing"
                exit 1
            fi
        done
    fi

    # -----------------------------------------------------------------------
    # BUILD PHASE
    # -----------------------------------------------------------------------
    if [ "$SKIP_BUILD" = false ]; then
        banner "BUILD PHASE"

        # Check if base is in the target list
        local base_in_targets=false
        local has_child_targets=false
        for entry in "${targets_to_run[@]}"; do
            local k
            k=$(target_key "$entry")
            if [ "$k" = "base" ]; then
                base_in_targets=true
            else
                has_child_targets=true
            fi
        done

        # Always build base first — child images need FROM ...:latest
        # If base isn't explicitly requested but child targets are, build it
        # automatically (mirrors what CI does in build_test.yml).
        local base_built=false
        local base_entry="${TARGETS[0]}"  # base is always first
        if [ "$base_in_targets" = true ] || [ "$has_child_targets" = true ]; then
            if build_image "base" "$(target_image "$base_entry")" "$(target_dockerfile "$base_entry")"; then
                base_built=true
                # If base was auto-added (not in user's target list), don't
                # count it in BUILD_PASSED — move it to a neutral note
                if [ "$base_in_targets" = false ]; then
                    # Remove from BUILD_PASSED (it was added by build_image)
                    local tmp=()
                    for p in "${BUILD_PASSED[@]}"; do
                        [ "$p" != "base" ] && tmp+=("$p")
                    done
                    BUILD_PASSED=("${tmp[@]+"${tmp[@]}"}")
                    log INFO "Base image built automatically (required by child images)"
                fi
            else
                log ERROR "Base image build failed. Cannot build child images."
                # Mark all child targets as skipped
                for other in "${targets_to_run[@]}"; do
                    local other_key
                    other_key=$(target_key "$other")
                    if [ "$other_key" != "base" ]; then
                        BUILD_SKIPPED+=("${other_key}")
                    fi
                done
                # Skip to summary
                print_summary || exit 1
                exit 0
            fi
        fi

        # Build remaining targets
        for entry in "${targets_to_run[@]}"; do
            local key
            key=$(target_key "$entry")
            [ "$key" = "base" ] && continue

            build_image "$key" "$(target_image "$entry")" "$(target_dockerfile "$entry")" "$(target_platform "$entry")" || true
        done
    fi

    # -----------------------------------------------------------------------
    # SMOKE TEST PHASE
    # -----------------------------------------------------------------------
    if [ "$BUILD_ONLY" = false ]; then
        banner "SMOKE TEST PHASE"

        for entry in "${targets_to_run[@]}"; do
            local key image smoke_cmd venv_prefix
            key=$(target_key "$entry")
            image=$(target_image "$entry")
            smoke_cmd=$(target_smoke_cmd "$entry")
            venv_prefix=$(target_venv_prefix "$entry")

            # Skip if build failed (unless we skipped building)
            if [ "$SKIP_BUILD" = false ]; then
                local build_failed=false
                for f in "${BUILD_FAILED[@]+"${BUILD_FAILED[@]}"}"; do
                    if [ "$f" = "$key" ]; then
                        build_failed=true
                        break
                    fi
                done
                # Also skip if it was in BUILD_SKIPPED
                for s in "${BUILD_SKIPPED[@]+"${BUILD_SKIPPED[@]}"}"; do
                    if [ "$s" = "$key" ]; then
                        build_failed=true
                        break
                    fi
                done
                if [ "$build_failed" = true ]; then
                    log WARN "Skipping smoke test for ${key} (build failed/skipped)"
                    SMOKE_SKIPPED+=("${key}")
                    continue
                fi
            fi

            # Run the appropriate smoke test
            if [ "$key" = "base" ]; then
                smoke_test_base "$image" || true
            else
                smoke_test_module "$key" "$image" "$smoke_cmd" "$venv_prefix" || true
            fi
        done
    fi

    # -----------------------------------------------------------------------
    # PIPELINE INTEGRATION PHASE
    # -----------------------------------------------------------------------
    if [ "$WITH_INTEGRATION" = true ]; then
        banner "PIPELINE INTEGRATION PHASE"

        # 2a. Compose YAML validation
        log INFO "Validating docker-compose-luigi.yml ..."
        if docker compose -f bin/docker-compose-luigi.yml config >/dev/null 2>&1; then
            log OK "  compose-yaml: valid"
            INTEGRATION_PASSED+=("compose-yaml")
        else
            log ERROR "  compose-yaml: INVALID"
            INTEGRATION_FAILED+=("compose-yaml")
        fi

        # 2b. Bash syntax validation
        log INFO "Checking bash syntax of run_long_term_forecasts.sh ..."
        if bash -n bin/run_long_term_forecasts.sh 2>/dev/null; then
            log OK "  bash-syntax: OK"
            INTEGRATION_PASSED+=("bash-syntax")
        else
            log ERROR "  bash-syntax: FAILED"
            INTEGRATION_FAILED+=("bash-syntax")
        fi

        # 2c. Schedule query functional test (only if ltforecast image exists)
        local lt_image="mabesa/sapphire-lt-forecasting:${IMAGE_TAG}"
        if docker image inspect "$lt_image" >/dev/null 2>&1; then
            log INFO "Running schedule query smoke test (--today 2026-03-25) ..."

            # Source common_functions to derive volume paths from the env file
            source bin/utils/common_functions.sh

            # Temporarily disable set -e to capture read_configuration output
            # (it prints banners we don't need). We only need the exported vars.
            local rc_output
            rc_output=$(read_configuration "$INTEGRATION_ENV_PATH" 2>&1) || true

            local schedule_out
            schedule_out=$(docker run --rm \
                -v "${ieasyhydroforecast_data_ref_dir}/config:${ieasyhydroforecast_container_data_ref_dir}/config" \
                -v "${ieasyhydroforecast_data_ref_dir}/intermediate_data:${ieasyhydroforecast_container_data_ref_dir}/intermediate_data" \
                -e "ieasyhydroforecast_env_file_path=${ieasyhydroforecast_env_file_path}" \
                -e "IN_DOCKER=True" \
                "$lt_image" \
                .venv/bin/python lt_schedule_query.py --today 2026-03-25 2>/dev/null) || true

            if [ -n "$schedule_out" ]; then
                # Verify active_modes is non-empty
                local modes
                modes=$(python3 -c "import json,sys; d=json.loads(sys.argv[1]); print(','.join(d.get('active_modes',[])))" "$schedule_out" 2>/dev/null) || true
                if [ -n "$modes" ]; then
                    log OK "  schedule-query: active_modes=${modes}"
                    INTEGRATION_PASSED+=("schedule-query")
                else
                    log ERROR "  schedule-query: returned empty active_modes"
                    log ERROR "  Output: ${schedule_out}"
                    INTEGRATION_FAILED+=("schedule-query")
                fi
            else
                log ERROR "  schedule-query: no output or container failed"
                INTEGRATION_FAILED+=("schedule-query")
            fi
        else
            log WARN "Skipping schedule-query test (${lt_image} not available)"
        fi

        # 2d. Dry-run validation
        log INFO "Running dry-run validation ..."
        if bash bin/run_long_term_forecasts.sh --dry-run "$INTEGRATION_ENV_PATH" >/dev/null 2>&1; then
            log OK "  dry-run: OK"
            INTEGRATION_PASSED+=("dry-run")
        else
            log ERROR "  dry-run: FAILED"
            INTEGRATION_FAILED+=("dry-run")
        fi
    fi

    # -----------------------------------------------------------------------
    # SUMMARY
    # -----------------------------------------------------------------------
    print_summary
    exit $?
}

main "$@"
