#!/usr/bin/env bash
# Run only in a disposable kind cluster. The caller supplies the cluster name.
set -euo pipefail
backend=${1:?choose postgres or mariadb}
cluster=${2:?supply a disposable kind cluster name}
namespace="schedlock-$backend"
k() { kubectl --context "kind-$cluster" -n "$namespace" "$@"; }
k create namespace "$namespace"
diagnostics() {
    k get pods -o wide || true
    k get events --sort-by=.metadata.creationTimestamp | tail -30 || true
    k logs -l app=worker --tail=40 --prefix || true
    k logs database --tail=25 || true
}
trap 'if [[ $? != 0 ]]; then diagnostics; fi' EXIT

build=$(mktemp -d)
cargo test --locked --release -p schedlock --all-features --test capacity --no-run --message-format=json |
    jq -r 'select(.target.name=="capacity" and .executable!=null) | .executable' > "$build/path"
cp "$(cat "$build/path")" "$build/runner"
docker build -t schedlock-ci:local -f - "$build" <<'IMAGE'
FROM debian:trixie-slim
COPY runner /runner
USER 65534
ENTRYPOINT ["/runner","--ignored","--exact","capacity","--nocapture"]
IMAGE
kind load docker-image schedlock-ci:local --name "$cluster"

case "$backend" in
    postgres)
        k run database --image=postgres:16 --env=POSTGRES_PASSWORD=test --port=5432
        url=postgres://postgres:test@database:5432/postgres
        ;;
    mariadb)
        k run database --image=mariadb:11.4 --port=3306 --env=MARIADB_ROOT_PASSWORD=test \
            --env=MARIADB_USER=worker --env=MARIADB_PASSWORD=test --env=MARIADB_DATABASE=schedlock
        url=mysql://worker:test@database:3306/schedlock
        ;;
    *) exit 2 ;;
esac
k expose pod database
k run driver --image=schedlock-ci:local --image-pull-policy=Never --env="DATABASE_URL=$url" --command -- sleep infinity
k wait --for=condition=Ready pod/driver pod/database --timeout=180s
drive() {
    k exec driver -- env "POD_ACTION=$1" /runner --ignored --exact capacity --nocapture
}
drive init
k apply -f - <<YAML
apiVersion: apps/v1
kind: Deployment
metadata:
  name: workers
spec:
  replicas: 3
  strategy:
    rollingUpdate:
      maxSurge: 1
      maxUnavailable: 0
  selector:
    matchLabels: {app: worker}
  template:
    metadata:
      labels: {app: worker}
    spec:
      terminationGracePeriodSeconds: 45
      containers:
        - name: worker
          image: schedlock-ci:local
          imagePullPolicy: Never
          env:
            - {name: POD_ACTION, value: worker}
            - {name: REVISION, value: "1"}
            - {name: DATABASE_URL, value: "$url"}
          readinessProbe:
            exec:
              command: ["test", "-f", "/tmp/ready"]
            periodSeconds: 1
            failureThreshold: 2
          livenessProbe:
            exec:
              command: ["test", "-f", "/tmp/live"]
            initialDelaySeconds: 15
            periodSeconds: 5
YAML
k rollout status deployment/workers --timeout=150s
drive rollout
k set env deployment/workers REVISION=2
k rollout status deployment/workers --timeout=150s
drive verify
drive interrupt | tee "$build/interruption"
victim=$(sed -n 's/^victim=//p' "$build/interruption")
occurrence=$(sed -n 's/^occurrence=//p' "$build/interruption")
[[ $victim == workers-* && -n $occurrence ]]
k delete pod "$victim" --grace-period=1 --timeout=60s
k rollout status deployment/workers --timeout=90s
k exec driver -- env POD_ACTION=recover "OCCURRENCE=$occurrence" /runner --ignored --exact capacity --nocapture
if [[ ${3:-} == --recovery-only ]]; then
    exit 0
fi
k scale deployment/workers --replicas=2
k rollout status deployment/workers --timeout=90s
k get pods -o wide
drive load | tee "$build/results"
if [[ -n ${GITHUB_STEP_SUMMARY:-} ]]; then
    grep 'Kubernetes:' "$build/results" >> "$GITHUB_STEP_SUMMARY"
fi
