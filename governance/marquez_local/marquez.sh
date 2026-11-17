#!/usr/bin/env bash
# Marquez without Docker: the API (one jar from Maven Central), its Postgres (run as your
# user, no sudo) and, optionally, the web UI (served by Node 18).
#
#   governance/marquez_local/marquez.sh install        # API + database (~100 MB)
#   governance/marquez_local/marquez.sh install-web    # web UI: the build from the official image (~11 MB)
#   governance/marquez_local/marquez.sh install-web --build   # ... or built from source (~1.5 GB RAM)
#   governance/marquez_local/marquez.sh start          # API on :5002 (admin :5003), UI on :3001 if installed
#   governance/marquez_local/marquez.sh status
#   governance/marquez_local/marquez.sh stop
#   governance/marquez_local/marquez.sh uninstall      # deletes everything below MARQUEZ_LOCAL_HOME
#
# Needs: Java 17+, PostgreSQL server binaries (Ubuntu: postgresql package, any version >= 12),
# curl; install-web also needs conda (for Node 18). Everything goes to MARQUEZ_LOCAL_HOME
# (default ~/.local/share/marquez), outside the repo.
set -euo pipefail

VERSION=0.50.0
JAR_SHA256=56bbac585c3eb9d3409ef2026383233af81eebf6633a20597789292b40924343   # Maven Central .sha256
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
MH=${MARQUEZ_LOCAL_HOME:-$HOME/.local/share/marquez}
PG_PORT=5433 API_PORT=5002 ADMIN_PORT=5003 WEB_PORT=3001
JAR=$MH/marquez-api-$VERSION.jar
PGDATA=$MH/pgdata
LOGS=$MH/logs

log() { printf '[marquez] %s\n' "$*"; }
die() { printf '[marquez] ERROR: %s\n' "$*" >&2; exit 1; }

pg_bin() {   # newest PostgreSQL server binaries, or PG_BIN if set
  if [[ -n "${PG_BIN:-}" ]]; then echo "$PG_BIN"; return; fi
  local d; d=$(ls -d /usr/lib/postgresql/*/bin 2>/dev/null | sort -V | tail -1)
  [[ -x "$d/pg_ctl" ]] || die "PostgreSQL server binaries not found: install postgresql, or set PG_BIN"
  echo "$d"
}
java_bin() {
  local j=${JAVA_HOME:+$JAVA_HOME/bin/}java
  command -v "$j" >/dev/null || die "java not found (Java 17+ needed)"
  local v; v=$("$j" -version 2>&1 | sed -n 's/.*version "\([0-9]*\).*/\1/p' | head -1)
  (( v >= 17 )) || die "Java $v found, Marquez needs 17+"
  echo "$j"
}
pid_alive() { [[ -f "$1" ]] && kill -0 "$(cat "$1")" 2>/dev/null; }
wait_http() {   # url, seconds
  for _ in $(seq "$2"); do curl -fs -o /dev/null "$1" && return 0; sleep 1; done
  return 1
}

install_api() {
  mkdir -p "$MH" "$LOGS"
  if [[ ! -f "$JAR" ]]; then
    log "downloading marquez-api $VERSION (41 MB) from Maven Central"
    curl -fsSL -o "$JAR.part" \
      "https://repo1.maven.org/maven2/io/github/marquezproject/marquez-api/$VERSION/marquez-api-$VERSION.jar"
    echo "$JAR_SHA256  $JAR.part" | sha256sum -c - >/dev/null || { rm -f "$JAR.part"; die "checksum mismatch"; }
    mv "$JAR.part" "$JAR"
  fi
  java_bin >/dev/null
  local bin; bin=$(pg_bin)
  if [[ ! -d "$PGDATA" ]]; then
    log "creating the database cluster in $PGDATA (port $PG_PORT, listening on 127.0.0.1 only)"
    "$bin/initdb" -D "$PGDATA" -U postgres --auth-local=trust --auth-host=md5 >"$LOGS/initdb.log"
    cat >>"$PGDATA/postgresql.conf" <<EOF
port = $PG_PORT
listen_addresses = '127.0.0.1'
unix_socket_directories = '$PGDATA'
EOF
    "$bin/pg_ctl" -D "$PGDATA" -l "$LOGS/postgres.log" -w start >/dev/null
    "$bin/psql" -h "$PGDATA" -p "$PG_PORT" -U postgres -v ON_ERROR_STOP=1 -q <<EOF
CREATE USER marquez WITH PASSWORD 'marquez';
CREATE DATABASE marquez OWNER marquez;
EOF
    "$bin/pg_ctl" -D "$PGDATA" -w stop >/dev/null
  fi
  log "API installed in $MH"
}

install_node() {
  local conda=${CONDA_EXE:-$(command -v conda || echo "$HOME/miniconda3/bin/conda")}
  [[ -x "$conda" ]] || die "conda not found (used to install Node 18): set CONDA_EXE"
  if [[ ! -x "$MH/node/bin/node" ]]; then
    log "installing Node 18 in $MH/node (conda-forge)"
    "$conda" create -y -q -p "$MH/node" -c conda-forge --override-channels "nodejs=18" >/dev/null
  fi
  export PATH="$MH/node/bin:$PATH"
}

serve_deps() {   # in the current dir: the proxy server's two dependencies, at the lock file's versions
  local express proxy
  express=$(node -p "require('./package-lock.json').packages['node_modules/express'].version")
  proxy=$(node -p "require('./package-lock.json').packages['node_modules/http-proxy-middleware'].version")
  rm -f package-lock.json   # the UI's full lock: npm would install all of its dependencies
  echo '{"name": "marquez-web-local", "private": true}' >package.json
  npm install --no-audit --no-fund --loglevel=error "express@$express" "http-proxy-middleware@$proxy" \
    >>"$LOGS/npm-serve.log" 2>&1 || die "npm install failed, see $LOGS/npm-serve.log"
}

install_web() {   # default: the build from the official image; --build: build from source
  mkdir -p "$MH" "$LOGS"
  [[ -f "$MH/web/setupProxy.js" ]] && { log "web UI already installed"; return; }
  install_node
  if [[ "${1:-}" != "--build" ]]; then
    log "fetching the built UI from the marquezproject/marquez-web:$VERSION image (~11 MB, no Docker)"
    rm -rf "$MH/web.tmp"
    python3 "$HERE/fetch_web.py" "$VERSION" "$MH/web.tmp" || die "fetch failed (try: install-web --build)"
    ( cd "$MH/web.tmp" && serve_deps )
    rm -rf "$MH/web" && mv "$MH/web.tmp" "$MH/web" && rm -rf "$MH/src"
    log "web UI installed in $MH/web"
    return
  fi
  local src=$MH/src
  if [[ ! -d "$src/marquez-$VERSION/web/node_modules" ]]; then   # kept after a failed build: retries skip this
    rm -rf "$src"; mkdir -p "$src"
    log "downloading Marquez $VERSION web sources"
    curl -fsSL "https://codeload.github.com/MarquezProject/marquez/tar.gz/refs/tags/$VERSION" \
      | tar xz -C "$src" "marquez-$VERSION/web"
    log "npm ci (about 1 minute)"
    ( cd "$src/marquez-$VERSION/web" &&
      npm ci --no-audit --no-fund --loglevel=error >"$LOGS/npm-ci.log" 2>&1 ) || die "npm ci failed, see $LOGS/npm-ci.log"
  fi
  (
    cd "$src/marquez-$VERSION/web"
    # webpack needs ~1.5 GB of RAM: stop the API (`stop`) on small machines; a capped heap collects earlier
    log "build (several minutes, ~1.5 GB of RAM)"
    NODE_OPTIONS=${NODE_OPTIONS:---max-old-space-size=1536} REACT_APP_ADVANCED_SEARCH=false \
      npm run build >"$LOGS/npm-build.log" 2>&1 \
      || die "build failed, see $LOGS/npm-build.log ('Killed': not enough memory, see the readme)"
    # keep only what serving needs: the build, the proxy server and its two dependencies
    rm -rf "$MH/web.tmp"; mkdir -p "$MH/web.tmp"
    cp -r dist setupProxy.js package-lock.json "$MH/web.tmp/"
    cd "$MH/web.tmp" && serve_deps
  )
  rm -rf "$MH/web" && mv "$MH/web.tmp" "$MH/web"
  rm -rf "$src"
  log "web UI installed in $MH/web"
}

start() {
  [[ -f "$JAR" && -d "$PGDATA" ]] || die "not installed: run '$0 install' first"
  mkdir -p "$LOGS"
  local bin; bin=$(pg_bin)
  if ! "$bin/pg_ctl" -D "$PGDATA" status >/dev/null 2>&1; then
    log "starting Postgres on 127.0.0.1:$PG_PORT"
    "$bin/pg_ctl" -D "$PGDATA" -l "$LOGS/postgres.log" -w start >/dev/null
  fi
  if ! pid_alive "$MH/api.pid"; then
    log "starting the API on http://localhost:$API_PORT (log: $LOGS/api.log)"
    # setsid: own session, so closing this terminal (or the WSL shell) does not stop it
    setsid nohup "$(java_bin)" -Duser.timezone=UTC -Dlog4j2.formatMsgNoLookups=true \
      -jar "$JAR" server "$HERE/marquez.yml" >"$LOGS/api.log" 2>&1 </dev/null &
    echo $! >"$MH/api.pid"
    wait_http "http://127.0.0.1:$ADMIN_PORT/healthcheck" 120 || die "API not healthy after 120 s, see $LOGS/api.log"
  fi
  if [[ -f "$MH/web/setupProxy.js" ]] && ! pid_alive "$MH/web.pid"; then
    log "starting the web UI on http://localhost:$WEB_PORT"
    (cd "$MH/web" && MARQUEZ_HOST=127.0.0.1 MARQUEZ_PORT=$API_PORT WEB_PORT=$WEB_PORT \
       exec setsid nohup "$MH/node/bin/node" setupProxy.js >"$LOGS/web.log" 2>&1 </dev/null) &
    echo $! >"$MH/web.pid"
    wait_http "http://127.0.0.1:$WEB_PORT/healthcheck" 30 || die "web UI not up, see $LOGS/web.log"
  fi
  status
}

stop() {
  for svc in web api; do
    if pid_alive "$MH/$svc.pid"; then
      kill "$(cat "$MH/$svc.pid")"; log "stopped $svc"
    fi
    rm -f "$MH/$svc.pid"
  done
  if [[ -d "$PGDATA" ]] && "$(pg_bin)/pg_ctl" -D "$PGDATA" status >/dev/null 2>&1; then
    "$(pg_bin)/pg_ctl" -D "$PGDATA" -w stop >/dev/null; log "stopped Postgres"
  fi
}

status() {
  local ok=0
  curl -fs -o /dev/null "http://127.0.0.1:$ADMIN_PORT/healthcheck" \
    && log "API     up    http://localhost:$API_PORT/api/v1/namespaces" || { log "API     down"; ok=1; }
  if [[ -f "$MH/web/setupProxy.js" ]]; then
    curl -fs -o /dev/null "http://127.0.0.1:$WEB_PORT/healthcheck" \
      && log "web UI  up    http://localhost:$WEB_PORT" || { log "web UI  down"; ok=1; }
  else
    log "web UI  not installed ('$0 install-web')"
  fi
  return $ok
}

case "${1:-}" in
  install) install_api ;;
  install-web) install_web "${2:-}" ;;
  start) start ;;
  stop) stop ;;
  status) status ;;
  uninstall) stop || true; rm -rf "$MH"; log "removed $MH" ;;
  *) sed -n '2,15p' "$0"; exit 2 ;;
esac
