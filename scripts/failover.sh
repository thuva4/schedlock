#!/usr/bin/env bash
# Run only against disposable Docker containers on a private, per-run network.
set -euo pipefail
backend=${1:?expected postgres or mariadb}
cargo test --locked -p schedlock --all-features --test failover --no-run
network="schedlock-$backend-$$-$RANDOM"
primary="$network-primary"
replica="$network-replica"
proxy="$network-proxy"
cleanup() {
    docker rm -fv "$proxy" "$primary" "$replica" >/dev/null 2>&1 || true
    docker network rm "$network" >/dev/null 2>&1 || true
}
docker network create "$network" >/dev/null
trap cleanup EXIT
wait_for() {
    for _ in {1..90}; do
        if "$@" 2>/dev/null; then return 0; fi
        sleep 1
    done
    docker logs --tail 30 "$primary" || true
    docker logs --tail 30 "$replica" || true
    return 1
}
pg() { docker exec "$1" psql -v ON_ERROR_STOP=1 -U postgres -Atc "$2"; }
maria() { docker exec "$1" mariadb -uroot -ptest -Nse "$2"; }
ready_pg() { docker exec "$1" pg_isready -h 127.0.0.1 -U postgres >/dev/null; }
ready_maria() { docker exec "$1" healthcheck.sh --connect --innodb_initialized; }
run_proxy() {
    docker run -d --network "$network" --name "$proxy" -p "127.0.0.1:$2:9000" alpine/socat \
        TCP-LISTEN:9000,fork,reuseaddr "TCP:$1:$port" >/dev/null
}
if [[ $backend == postgres ]]; then
    port=5432
    query=pg
    docker run -d --network "$network" --name "$primary" -e POSTGRES_PASSWORD=test postgres:16
    wait_for ready_pg "$primary"
    docker exec "$primary" sh -c 'echo "host replication postgres all scram-sha-256" >> "$PGDATA/pg_hba.conf"'
    pg "$primary" "SELECT pg_reload_conf()"
    docker run -d --network "$network" --name "$replica" -e PGPASSWORD=test -e SOURCE="$primary" \
        --entrypoint bash postgres:16 -ec \
        'chown postgres:postgres "$PGDATA" && gosu postgres pg_basebackup -h "$SOURCE" -U postgres -D "$PGDATA" -R -X stream && chmod 700 "$PGDATA" && exec gosu postgres postgres'
    wait_for ready_pg "$replica"
    [[ $(pg "$replica" "SELECT pg_is_in_recovery()") == t ]]
    prefix=postgres://postgres:test
    db=postgres
elif [[ $backend == mariadb ]]; then
    port=3306
    query=maria
    docker run -d --network "$network" --name "$primary" -e MARIADB_ROOT_PASSWORD=test \
        mariadb:11.4 --server-id=1 --log-bin=binlog --binlog-format=ROW
    docker run -d --network "$network" --name "$replica" -e MARIADB_ROOT_PASSWORD=test \
        mariadb:11.4 --server-id=2 --read-only=ON
    wait_for ready_maria "$primary"
    wait_for ready_maria "$replica"
    maria "$primary" "CREATE USER 'repl'@'%' IDENTIFIED BY 'test'; GRANT REPLICATION SLAVE ON *.* TO 'repl'@'%'"
    read -r logfile pos _ <<< "$(maria "$primary" 'SHOW MASTER STATUS')"
    maria "$replica" "CHANGE MASTER TO MASTER_HOST='$primary', MASTER_USER='repl',
        MASTER_PASSWORD='test', MASTER_LOG_FILE='$logfile', MASTER_LOG_POS=$pos; START SLAVE"
    maria "$primary" "CREATE DATABASE schedlock; CREATE USER 'worker'@'%' IDENTIFIED BY 'test';
        GRANT ALL ON schedlock.* TO 'worker'@'%'"
    prefix=mysql://worker:test
    db=schedlock
else
    exit 2
fi

run_proxy "$primary" ""
local_port=$(docker port "$proxy" 9000/tcp | head -1 | cut -d: -f2)
export SCHEDLOCK_TEST_WRITER="$prefix@127.0.0.1:$local_port/$db"
cargo test --locked -p schedlock --all-features --test failover -- --ignored --nocapture &
runner=$!
replicated() {
    local table=schedlock_triggers
    if [[ $backend == mariadb ]]; then table=schedlock.schedlock_triggers; fi
    [[ $("$query" "$replica" "SELECT COUNT(*) FROM $table WHERE state='Running'") == 1 ]]
}
wait_for replicated
docker kill "$primary"
docker rm -f "$proxy"
# Force loss of the four-second lease before the endpoint becomes available.
sleep 6
if [[ $backend == postgres ]]; then
    pg "$replica" "SELECT pg_promote(true, 30)"
    [[ $(pg "$replica" "SELECT pg_is_in_recovery()") == f ]]
else
    maria "$replica" "STOP SLAVE; RESET SLAVE ALL; SET GLOBAL read_only=OFF"
fi
run_proxy "$replica" "$local_port"
wait "$runner"
