#!/bin/bash

# This script runs the daily maintenance workflow via Luigi.
#
# It replaces the individual daily maintenance cron jobs with a single
# Luigi-orchestrated pipeline that enforces dependency order:
#   PrepRunoff + Gateway → LinReg → ML → PostProcessing → Frontend
#
# Usage: bash bin/run_daily_maintenance.sh <env_file_path>
#
# The original individual maintenance scripts (daily_*.sh) remain
# functional for manual invocation.

# Source the common functions
source "$(dirname "$0")/utils/common_functions.sh"

# Print the banner
print_banner
echo "| Running Daily Maintenance via Luigi"

# Read the configuration from the .env file
read_configuration "$1"

RECAP_SCHEDULED=false
if [[ "${SAPPHIRE_RECAP_SCHEDULED_WEATHER:-}" =~ ^[[:space:]]*[Tt][Rr][Uu][Ee][[:space:]]*$ ]]; then
    RECAP_SCHEDULED=true
    # The Compose service mounts this same deployment-local intermediate directory.
    RECAP_DAILY_LOCK="$ieasyhydroforecast_data_ref_dir/intermediate_data/.recap_daily_maintenance.lock"
    if ! mkdir -m 700 "$RECAP_DAILY_LOCK" 2>/dev/null; then
        echo '| Recap daily maintenance lock could not be acquired. No jobs were started.' >&2
        exit 1
    fi
    cleanup_recap_daily() {
        cleanup
        if [ "${RECAP_CLEANUP_UNCONFIRMED:-false}" = false ]; then
            rmdir "$RECAP_DAILY_LOCK"
        fi
    }
    trap cleanup_recap_daily EXIT
fi

# Always talk to the daemon via its Docker DNS name
LUIGI_SCHEDULER_HOST="luigi-daemon"
LUIGI_SCHEDULER_PORT="8082"
echo "| Luigi scheduler URL set to: http://${LUIGI_SCHEDULER_HOST}:${LUIGI_SCHEDULER_PORT}"

# Establish SSH tunnel (if required)
establish_ssh_tunnel

# Set the trap to clean up processes on exit
if [ "$RECAP_SCHEDULED" = false ]; then
    trap cleanup EXIT
fi

# Ensure a stable Compose project so services share the same network
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-sapphire}"

# Ensure the Luigi daemon container exists and is running
DAEMON_CID=$(docker compose -f bin/docker-compose-luigi.yml ps -q luigi-daemon)
if [ -n "$DAEMON_CID" ] && docker inspect -f '{{.State.Running}}' "$DAEMON_CID" 2>/dev/null | grep -q true; then
    echo "| Luigi daemon (compose) already running; skipping start"
else
    echo "| Starting Luigi daemon via compose"
    docker compose -f bin/docker-compose-luigi.yml up -d luigi-daemon
fi

# Wait for the daemon to be ready
echo -n "| Waiting for Luigi daemon to be ready"
for i in {1..60}; do
    if curl -fsS "http://localhost:${LUIGI_SCHEDULER_PORT}/" >/dev/null; then
        echo " - ready"
        break
    fi
    echo -n "."
    sleep 1
done

echo "| Starting daily maintenance workflow..."

# Create a luigi.cfg file with explicit scheduler host/port
cat > temp_luigi.cfg <<EOF
[core]
scheduler_host = ${LUIGI_SCHEDULER_HOST}
scheduler_port = ${LUIGI_SCHEDULER_PORT}

[worker]
check_complete_on_run = true
EOF

# Luigi's task-failure return codes default to ZERO (luigi/retcodes.py:
# task_failed, missing_data, already_running, scheduling_error and not_run are
# all 0; only unhandled_exception defaults to 4). A failed task would therefore
# exit 0 and any status this script returns would be meaningless.
#
# LUIGI_CONFIG_PATH is required, not optional: Luigi resolves the bare
# 'luigi.cfg' entry in its default search path relative to the process CWD, and
# the Compose service sets working_dir: /app/apps/pipeline, so the image's own
# apps/pipeline/luigi.cfg wins and the file mounted at /app/luigi.cfg is never
# read. LUIGI_CONFIG_PATH goes through add_config_path(), which APPENDS to the
# search path rather than replacing it, so the image's [core]/[resources]/
# [worker] settings still apply and [retcode] is layered on top.
cat >> temp_luigi.cfg <<'EOF'

[retcode]
unhandled_exception = 4
missing_data = 5
task_failed = 1
already_running = 6
scheduling_error = 7
not_run = 8
EOF
LUIGI_RETCODE_DOCKER_ARGS=(-e LUIGI_CONFIG_PATH=/app/luigi.cfg)

# Scheduled Recap replay is limited to registered DAY plans. Snapshot the
# reserved issue dates before any ordinary forecast writer can run.
recap_daily() {
    # Import the named command so an older image fails before its generic
    # default workflow can run in place of the requested preflight or replay.
    docker compose -f bin/docker-compose-luigi.yml run --no-deps -T --user root --rm \
        daily-maintenance uv run python -c \
        'import sys; from apps.pipeline.pipeline_docker import run_recap_daily_maintenance; raise SystemExit(run_recap_daily_maintenance(sys.argv[1:]))' \
        "$@"
}

recap_iso_day() {
    local checked
    checked=$(date -u -d "$1" +%F 2>/dev/null || date -u -j -f %F "$1" +%F 2>/dev/null)
    [[ "$checked" = "$1" && "$1" != 0000-* ]]
}

RECAP_PREFLIGHT_STATUS=0
RECAP_CLEANUP_UNCONFIRMED=false
RECAP_ISSUE=
RECAP_RESERVED_DATES=
RECAP_MAINTENANCE_ENV=()
RECAP_LATEST_EXCLUSIONS=()
if [ "$RECAP_SCHEDULED" = true ]; then
    RECAP_PREFLIGHT_OUTPUT=$(recap_daily --preflight)
    RECAP_PREFLIGHT_STATUS=$?
    if [ "$RECAP_PREFLIGHT_STATUS" -eq 78 ]; then
        RECAP_CLEANUP_UNCONFIRMED=true
    fi
    if [ "$RECAP_PREFLIGHT_STATUS" -eq 0 ]; then
        RECAP_PREFLIGHT_LINE=$(printf '%s\n' "$RECAP_PREFLIGHT_OUTPUT" | sed -n '/^RECAP_DAILY_V1 /p')
        RECAP_DAY_PATTERN='[0-9]{4}-[0-9]{2}-[0-9]{2}'
        if [ "$RECAP_PREFLIGHT_LINE" = "RECAP_DAILY_V1 disabled" ]; then
            :
        elif [[ "$RECAP_PREFLIGHT_LINE" =~ ^RECAP_DAILY_V1\ ($RECAP_DAY_PATTERN)\ (-|$RECAP_DAY_PATTERN(,$RECAP_DAY_PATTERN)*)$ ]]; then
            RECAP_ISSUE=${BASH_REMATCH[1]}
            RECAP_RESERVED_DATES=${BASH_REMATCH[2]}
            recap_iso_day "$RECAP_ISSUE" || RECAP_PREFLIGHT_STATUS=1
            if [ "$RECAP_RESERVED_DATES" != "-" ]; then
                IFS=, read -r -a RECAP_DATES <<< "$RECAP_RESERVED_DATES"
                for issue in "${RECAP_DATES[@]}"; do
                    recap_iso_day "$issue" || RECAP_PREFLIGHT_STATUS=1
                    RECAP_LATEST_EXCLUSIONS+=(--exclude-issue-date "$issue")
                done
                RECAP_MAINTENANCE_ENV+=(-e "SAPPHIRE_RECAP_MAINTENANCE_EXCLUDED_ISSUES=$RECAP_RESERVED_DATES")
            fi
        else
            RECAP_PREFLIGHT_STATUS=1
        fi
    fi
fi

if [ "$RECAP_PREFLIGHT_STATUS" -eq 0 ]; then
    # Use the original daily workflow and pass exclusions only to its worker.
    docker compose -f bin/docker-compose-luigi.yml run \
        -v $(pwd)/temp_luigi.cfg:/app/luigi.cfg \
        ${LUIGI_RETCODE_DOCKER_ARGS[@]+"${LUIGI_RETCODE_DOCKER_ARGS[@]}"} \
        ${RECAP_MAINTENANCE_ENV[@]+"${RECAP_MAINTENANCE_ENV[@]}"} \
        --user root \
        --rm \
        daily-maintenance
    COMPOSE_STATUS=$?
elif [ "$RECAP_CLEANUP_UNCONFIRMED" = true ]; then
    echo '| Recap replay container cleanup is unconfirmed. Maintenance writers were withheld.' >&2
    COMPOSE_STATUS=$RECAP_PREFLIGHT_STATUS
else
    echo '| Recap replay preflight failed. Running independent runoff maintenance only.' >&2
    docker compose -f bin/docker-compose-luigi.yml run \
        -v $(pwd)/temp_luigi.cfg:/app/luigi.cfg \
        ${LUIGI_RETCODE_DOCKER_ARGS[@]+"${LUIGI_RETCODE_DOCKER_ARGS[@]}"} \
        --user root --rm daily-maintenance uv run luigi \
        --scheduler-host "$LUIGI_SCHEDULER_HOST" --scheduler-port "$LUIGI_SCHEDULER_PORT" \
        --module apps.pipeline.pipeline_docker PrepRunoffMaintenance
    if [ "$?" -ne 0 ]; then
        echo '| Independent runoff maintenance failed.' >&2
    fi
    COMPOSE_STATUS=$RECAP_PREFLIGHT_STATUS
fi

if [ "$RECAP_CLEANUP_UNCONFIRMED" = false ]; then
    echo "| Daily maintenance task submitted to Luigi daemon"
    echo "| Check progress at: http://localhost:${LUIGI_SCHEDULER_PORT}"
fi

# The maintenance status includes Luigi's retcodes and refusal from preflight.
# An unrelated Luigi failure still permits replay and independent publication.
if [ "$COMPOSE_STATUS" -eq 0 ]; then
    echo "| Daily maintenance (Luigi): SUCCESS."
else
    echo "| Daily maintenance (Luigi): FAILED (exit ${COMPOSE_STATUS})."
fi

# Replay the captured Bishkek issue before latest, even when Luigi failed.
RECAP_REPLAY_STATUS=0
RECOVERY_STATUS=0
if [ "$RECAP_PREFLIGHT_STATUS" -eq 0 ]; then
    case ",$RECAP_RESERVED_DATES," in
        *",$RECAP_ISSUE,"*)
            [ -z "$RECAP_ISSUE" ] || {
                # If this shell or its Python worker is interrupted, keep the
                # lease until the replay child is confirmed stopped.
                RECAP_CLEANUP_UNCONFIRMED=true
                recap_daily --dispatch "$RECAP_ISSUE"
                RECAP_REPLAY_STATUS=$?
                case "$RECAP_REPLAY_STATUS" in
                    0|75|79) RECAP_CLEANUP_UNCONFIRMED=false ;;
                esac
                if [ "$RECAP_CLEANUP_UNCONFIRMED" = true ]; then
                    echo "| Recap replay container cleanup is unconfirmed (exit $RECAP_REPLAY_STATUS). Follow-on writers were withheld." >&2
                elif [ "$RECAP_REPLAY_STATUS" -eq 75 ]; then
                    echo "| Recap DAY replay remains pending for $RECAP_ISSUE."
                elif [ "$RECAP_REPLAY_STATUS" -eq 79 ]; then
                    echo "| Recap DAY replay failed for $RECAP_ISSUE (exit $RECAP_REPLAY_STATUS)." >&2
                fi
            }
            ;;
    esac
    if [ "$RECAP_CLEANUP_UNCONFIRMED" = false ]; then
        echo "| Recovering latest forecast issues..."
        bash bin/run_latest_forecast_recovery.sh "$1" --reuse-existing-tunnel \
            ${RECAP_LATEST_EXCLUSIONS[@]+"${RECAP_LATEST_EXCLUSIONS[@]}"}
        RECOVERY_STATUS=$?
    fi
fi
if [ "$RECOVERY_STATUS" -ne 0 ]; then
    echo "| Latest forecast recovery: FAILED (exit ${RECOVERY_STATUS})."
fi

# --- Long-horizon publication (after Luigi, before frontend) ---
# It can read stored observations even when Luigi failed upstream, but an
# unconfirmed replay cleanup blocks follow-on publication.
# --reuse-existing-tunnel: this wrapper already owns the tunnel lifecycle.
# Publication status is captured immediately and included in the sticky
# aggregate below; all nonzero publication exits fail the overall wrapper.
if [ "$RECAP_CLEANUP_UNCONFIRMED" = true ]; then
    PUBLICATION_STATUS=1
else
    echo "| Publishing long-horizon observation statistics..."
    bash bin/yearly_runoff_hydrograph_aggregation.sh "$1" --reuse-existing-tunnel
    PUBLICATION_STATUS=$?
    if [ "$PUBLICATION_STATUS" -eq 0 ]; then
        echo "| Long-horizon publication: SUCCESS."
    else
        echo "| Long-horizon publication: FAILED (exit ${PUBLICATION_STATUS})."
    fi
fi

# --- Frontend update (runs on host, not in Luigi DAG) ---
# Always run this, regardless of COMPOSE_STATUS or PUBLICATION_STATUS above.
# Its own status is captured immediately and aggregated below (sticky
# aggregate, same pattern as bin/initialize_site_backfill.sh's
# `overall_exit`, main() :594-608): the wrapper exits 0 only if ALL four
# stages succeeded. No `set -e`, no early exit.
echo "| Updating frontend dashboard..."
bash bin/daily_update_sapphire_frontend.sh "$1"
FRONTEND_STATUS=$?
if [ "$FRONTEND_STATUS" -eq 0 ]; then
    echo "| Frontend update completed"
else
    echo "| Frontend update FAILED (exit ${FRONTEND_STATUS})"
fi

OVERALL_STATUS=0
if [ "$RECAP_REPLAY_STATUS" -ne 0 ] || [ "$RECOVERY_STATUS" -ne 0 ] || [ "$COMPOSE_STATUS" -ne 0 ] || [ "$PUBLICATION_STATUS" -ne 0 ] || [ "$FRONTEND_STATUS" -ne 0 ]; then
    OVERALL_STATUS=1
fi
exit "$OVERALL_STATUS"
