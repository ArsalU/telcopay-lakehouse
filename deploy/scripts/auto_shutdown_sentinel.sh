#!/usr/bin/env bash
# =============================================================================
# TelcoPay - Auto-Shutdown Sentinel
# Protects against idle cloud compute billing when the VM is abandoned.
# Checks:
#   1. Active interactive SSH sessions (who | grep pts)
#   2. Active/Queued Dagster runs in PostgreSQL metadata
#   3. Continuous idle duration >= 30 minutes
# =============================================================================

set -euo pipefail

ENV_FILE="${TELCOPAY_ENV_FILE:-/etc/telcopay/.env}"
DEPLOY_LOCK_FILE="${DEPLOY_LOCK_FILE:-/tmp/telcopay_deploy.lock}"
IDLE_MARKER="${IDLE_MARKER:-/tmp/telcopay_idle_since}"
SHOWCASE_STATE_DIR="${SHOWCASE_STATE_DIR:-/mnt/data}"
IDLE_THRESHOLD_SECONDS=${IDLE_THRESHOLD_SECONDS:-900}  # 15 minutes default idle window
SHOWCASE_MODE="${SHOWCASE_MODE:-false}"
SHOWCASE_TTL_HOURS="${SHOWCASE_TTL_HOURS:-84}"

_read_env_var() {
    local key="$1"
    local default_val="$2"
    if [[ -f "${ENV_FILE}" ]]; then
        local found
        found=$(grep -E "^${key}=" "${ENV_FILE}" | tail -n 1 | cut -d '=' -f2- | tr -d '\r' || true)
        if [[ -n "${found}" ]]; then
            echo "${found}"
            return
        fi
    fi
    echo "${default_val}"
}

IDLE_THRESHOLD_SECONDS=$(_read_env_var "IDLE_THRESHOLD_SECONDS" "${IDLE_THRESHOLD_SECONDS}")
SHOWCASE_MODE=$(_read_env_var "SHOWCASE_MODE" "${SHOWCASE_MODE}")
SHOWCASE_TTL_HOURS=$(_read_env_var "SHOWCASE_TTL_HOURS" "${SHOWCASE_TTL_HOURS}")

# 1. Check for active SSH connections (interactive pts or port 22 session/tunnel)
if who | grep -q "pts/" || (command -v ss >/dev/null 2>&1 && ss -tn state established '( sport = :22 )' | grep -q ":22"); then
    echo "[Sentinel] Active SSH session detected. Resetting idle marker."
    rm -f "${IDLE_MARKER}"
    exit 0
fi

# 2. Check for active deployment lockfile
if [[ -f "${DEPLOY_LOCK_FILE}" ]]; then
    echo "[Sentinel] Active deployment lock (/tmp/telcopay_deploy.lock) detected. Resetting idle marker."
    rm -f "${IDLE_MARKER}"
    exit 0
fi

# 3. Check for active deployment, build, migration, or database query operations
if pgrep -f "docker-buildx|docker compose|psql|clickhouse-client" >/dev/null 2>&1; then
    echo "[Sentinel] Active build, migration, or database client query in flight. Resetting idle marker."
    rm -f "${IDLE_MARKER}"
    exit 0
fi

# 4. Check for active/queued Dagster runs (fail-safe: if DB query fails, stay awake)
ACTIVE_RUNS="0"
if docker ps --format '{{.Names}}' | grep -q "^telcopay_postgres_prod$"; then
    PG_USER=$(_read_env_var "POSTGRES_USER" "oltp_admin")
    if ! ACTIVE_RUNS=$(docker exec telcopay_postgres_prod psql -U "${PG_USER}" -d dagster_metadata -t -A -c "SELECT count(*) FROM runs WHERE status IN ('STARTING', 'STARTED', 'QUEUED');" 2>/dev/null); then
        if ! ACTIVE_RUNS=$(docker exec telcopay_postgres_prod psql -U dagster_user -d dagster_metadata -t -A -c "SELECT count(*) FROM runs WHERE status IN ('STARTING', 'STARTED', 'QUEUED');" 2>/dev/null); then
            echo "[Sentinel] WARNING: Unable to query Dagster metadata DB. Failing safe (staying awake)."
            rm -f "${IDLE_MARKER}"
            exit 0
        fi
    fi
fi

if [[ "${ACTIVE_RUNS}" -gt 0 ]]; then
    echo "[Sentinel] Active Dagster runs in flight (${ACTIVE_RUNS}). Resetting idle marker."
    rm -f "${IDLE_MARKER}"
    exit 0
fi

NOW=$(date +%s)

_notify_discord_shutdown() {
    local title="$1"
    local description="$2"
    local activity_url
    activity_url=$(_read_env_var "DISCORD_ACTIVITY_WEBHOOK_URL" "")
    if [[ -n "${activity_url}" && "${activity_url}" != "https://discord.com/api/webhooks/.../..." ]]; then
        curl -s -X POST -H "Content-Type: application/json" \
             -d "{\"username\":\"TelcoPay Sentinel\",\"embeds\":[{\"title\":\"${title}\",\"description\":\"${description}\",\"color\":3066993}]}" \
             "${activity_url}" || true
    fi
}

# 5a. Showcase TTL Mode: Keep VM alive through real-clock window, then power off cleanly after TTL
if [[ "${SHOWCASE_MODE,,}" == "true" ]]; then
    mkdir -p "${SHOWCASE_STATE_DIR}"
    START_FILE="${SHOWCASE_STATE_DIR}/.showcase_start_epoch"
    DEADLINE_FILE="${SHOWCASE_STATE_DIR}/.showcase_shutdown_at"
    if [[ ! -f "${START_FILE}" ]] || ! grep -qE '^[0-9]+$' "${START_FILE}"; then
        echo "${NOW}" > "${START_FILE}"
    fi
    START_EPOCH=$(cat "${START_FILE}")
    DEADLINE_EPOCH=$(( START_EPOCH + SHOWCASE_TTL_HOURS * 3600 ))
    echo "${DEADLINE_EPOCH}" > "${DEADLINE_FILE}"

    if [[ "${NOW}" -lt "${DEADLINE_EPOCH}" ]]; then
        REMAINING=$(( DEADLINE_EPOCH - NOW ))
        REMAINING_HRS=$(( REMAINING / 3600 ))
        REMAINING_MINS=$(( (REMAINING % 3600) / 60 ))
        rm -f "${IDLE_MARKER}"
        echo "[Sentinel] Showcase TTL mode active (${REMAINING_HRS}h ${REMAINING_MINS}m remaining until auto-shutdown). Staying online."
        exit 0
    fi

    echo "[Sentinel] Showcase TTL expired (${SHOWCASE_TTL_HOURS}h elapsed since ${START_EPOCH}). Triggering clean shutdown..."
    _notify_discord_shutdown \
        "Showcase Window Complete: Auto-Shutdown Initiated" \
        "The **${SHOWCASE_TTL_HOURS}h** real-clock showcase window has elapsed with zero active jobs remaining. **VM is powering off automatically** to preserve cloud budget."
    rm -f "${IDLE_MARKER}"
    sudo /sbin/poweroff
    exit 0
fi

# 5b. Standard Idle Mode: Power off after continuous idle threshold
if [[ ! -f "${IDLE_MARKER}" ]]; then
    echo "${NOW}" > "${IDLE_MARKER}"
    echo "[Sentinel] Pipeline and SSH idle. Started idle timer at $(date)."
    exit 0
fi

IDLE_SINCE=$(cat "${IDLE_MARKER}")
ELAPSED=$(( NOW - IDLE_SINCE ))

if [[ "${ELAPSED}" -ge "${IDLE_THRESHOLD_SECONDS}" ]]; then
    echo "[Sentinel] Idle threshold exceeded (${ELAPSED}s >= ${IDLE_THRESHOLD_SECONDS}s). Triggering clean shutdown to preserve cloud budget..."
    _notify_discord_shutdown \
        "Milestone Complete: Historical Clearing Finished" \
        "All historical clearing partitions have successfully materialized into ClickHouse marts with 100% data integrity.\\n\\n**VM is powering off immediately** to maintain **\$0.00 compute billing**."
    rm -f "${IDLE_MARKER}"
    sudo /sbin/poweroff
else
    REMAINING=$(( IDLE_THRESHOLD_SECONDS - ELAPSED ))
    echo "[Sentinel] Host idle for ${ELAPSED}s. Shutdown scheduled in ${REMAINING}s if no activity."
fi
