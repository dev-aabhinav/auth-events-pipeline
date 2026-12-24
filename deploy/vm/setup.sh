#!/usr/bin/env bash
# Set up the public demo on a fresh Ubuntu 24.04 VM (arm64 or amd64). M9.
#
# Run as root. cloud-init.yaml runs it at first boot; running it again is
# safe: it updates the code, keeps .env (and so every password), and
# restarts whatever changed.
#
# What ends up public: Grafana only, on port 3000, read-only, with no login
# at all. Keycloak, Airflow and the warehouse listen on 127.0.0.1 only; reach
# them with an SSH tunnel (docs/DEPLOY_VM.md). ADR 0029.
set -euo pipefail

REPO_URL="${REPO_URL:-https://github.com/dev-aabhinav/auth-events-pipeline.git}"
BRANCH="${BRANCH:-main}"
APP_DIR="${APP_DIR:-/opt/auth-events-pipeline}"

log() { printf '%s setup: %s\n' "$(date -u +%FT%TZ)" "$*"; }
# True when systemd runs this machine (a VM). Not "systemctl
# is-system-running": that fails while booting, when cloud-init runs.
has_systemd() { [ -d /run/systemd/system ]; }

# 1. Docker, from Ubuntu's own packages (no third-party repository).
#    Skipped when Docker with Compose is already there.
if ! docker compose version >/dev/null 2>&1; then
    log "installing Docker"
    export DEBIAN_FRONTEND=noninteractive
    apt-get update -q
    apt-get install -y -q docker.io docker-compose-v2 git python3
fi
# Container logs are capped (3 files of 10 MB each per container), so a demo
# left running for weeks can't fill the disk with logs.
if [ ! -f /etc/docker/daemon.json ] && [ -d /etc/docker ]; then
    log "capping container log size"
    printf '{\n  "log-driver": "json-file",\n  "log-opts": {"max-size": "10m", "max-file": "3"}\n}\n' \
        > /etc/docker/daemon.json
    if has_systemd; then
        systemctl restart docker
    fi
fi
if has_systemd; then
    systemctl enable --now docker
fi

# 2. The code: clone once, then fast-forward on later runs.
if [ -d "$APP_DIR/.git" ]; then
    log "updating $APP_DIR"
    git -C "$APP_DIR" fetch -q origin "$BRANCH"
    git -C "$APP_DIR" merge -q --ff-only FETCH_HEAD
else
    log "cloning into $APP_DIR"
    git clone -q --branch "$BRANCH" "$REPO_URL" "$APP_DIR"
fi
cd "$APP_DIR"

# 3. .env with new secrets, generated here and never copied anywhere.
#    make_env.py leaves an existing .env alone.
python3 deploy/vm/make_env.py \
    GRAFANA_PUBLISH_ADDRESS=0.0.0.0 \
    GRAFANA_ANONYMOUS_VIEWING=true \
    GRAFANA_DISABLE_LOGIN=true \
    GRAFANA_BASIC_AUTH=false

# 4. Build and start everything. Airflow's DAGs start unpaused, and the
#    simulator seeds its synthetic people and then generates traffic forever.
log "building and starting the stack (the first build takes several minutes)"
docker compose up -d --build

log "done. Grafana: http://<this VM's public IP>:3000 (open port 3000 in the cloud firewall)"
