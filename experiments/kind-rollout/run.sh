#!/bin/bash
# Runs the rollout trial on kind. See README.md in this folder.
#
#   bash run.sh up             create the cluster
#   bash run.sh image          build the image at HEAD and load it into the cluster
#   bash run.sh start SHAPE    deploy SHAPE and start its driver
#   bash run.sh wait SECONDS   wait for the driver, and exit 1 if it is still running
#   bash run.sh save SHAPE     write the driver's log to docs/runs/p6
#   bash run.sh trial SHAPE    start, wait, and save
#   bash run.sh down           delete the cluster
set -eu
here="$(cd "$(dirname "$0")" && pwd)"
root="$(git -C "$here" rev-parse --show-toplevel)"
cluster=synccache
out="${RUNS:-$root/docs/runs/p6}"
export PATH="$HOME/.orbstack/bin:$PATH"
export KUBECONFIG="${KUBECONFIG:-${TMPDIR:-/tmp}/synccache-kind.kubeconfig}"
commit="$(git -C "$root" rev-parse --short=12 HEAD)"
image="synccache-demo:$commit"

up() {
  kind create cluster --name "$cluster" --config "$here/kind.yaml" --kubeconfig "$KUBECONFIG" \
    --wait 120s ${KIND_IMAGE:+--image "$KIND_IMAGE"}
}

build_image() {
  if [ -n "$(git -C "$root" status --porcelain -- cmd internal '*.go' go.mod go.sum experiments/kind-rollout)" ] && [ -z "${ALLOW_DIRTY:-}" ]; then
    echo "the code has uncommitted changes, so a run could not name its commit" >&2
    exit 1
  fi
  work="$(mktemp -d)"
  arch="$(docker version --format '{{.Server.Arch}}')"
  (cd "$root" && GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go build -trimpath -o "$work/synccache-demo" ./cmd/synccache-demo)
  (cd "$root" && GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go build -trimpath -o "$work/driver" ./experiments/kind-rollout/driver)
  docker cp "$cluster-control-plane:/usr/bin/kubectl" "$work/kubectl"
  docker build --quiet -t "$image" -f "$here/Dockerfile" "$work"
  kind load docker-image --name "$cluster" "$image"
  rm -rf "$work"
}

# Each shape sets edits, sed edits to deploy.yaml, and args, the driver's flags. Only the design
# shapes use the design's settings. strategy=Recreate swaps the rolling update out after apply.
shape() {
  strategy=RollingUpdate
  edits=""
  lifecycle=""
  case "$1" in
    design) args='"-rounds=10"' ;;
    control) args='"-rounds=3","-restart=false","-idle=20s"' ;;
    recreate) strategy=Recreate; args='"-rounds=1","-expect-loss"' ;;
    tie) edits='s/-write-acks=2/-write-acks=0/'; args='"-rounds=3","-pairs=1000","-pair-rate=100"' ;;
    tie-steady) edits='s/-write-acks=2/-write-acks=0/'; args='"-rounds=3","-restart=false","-idle=12s","-pairs=1000","-pair-rate=100"' ;;
    gap) args='"-rounds=10","-pairs=200","-pair-rate=20","-pair-gap=3ms","-tolerate-undone-pairs=false"' ;;
    acks3) edits='s/-write-acks=2/-write-acks=3/'; args='"-rounds=5"' ;;
    prestop) lifecycle='{"preStop":{"sleep":{"seconds":5}}}'; args='"-rounds=5"' ;;
    hold) edits='s/-hold=0s/-hold=10s/'; args='"-rounds=5"' ;;
    r1) edits='s/-replicas=3/-replicas=1/;s/-write-acks=2/-write-acks=0/;s/maxSurge: 2/maxSurge: 1/'; args='"-rounds=5"' ;;
    size-r3) args='"-rounds=3","-fill=42000","-value=1024","-pod-reads=false","-write-rate=20"' ;;
    size-r1) edits='s/-replicas=3/-replicas=1/;s/-write-acks=2/-write-acks=0/;s/maxSurge: 2/maxSurge: 1/'; args='"-rounds=3","-fill=125000","-value=1024","-pod-reads=false","-write-rate=20"' ;;
    *) echo "no shape $1" >&2; exit 2 ;;
  esac
}

start() {
  shape "$1"
  kubectl delete job driver --ignore-not-found --wait
  kubectl delete deployment synccache --ignore-not-found --wait
  kubectl wait --for=delete pod -l app=synccache --timeout=60s >/dev/null 2>&1 || true
  sed -e "s|image: synccache-demo:kind|image: $image|" -e "$edits" "$here/deploy.yaml" | kubectl apply -f -
  if [ "$strategy" = Recreate ]; then
    kubectl patch deployment synccache --type=json -p \
      '[{"op":"remove","path":"/spec/strategy/rollingUpdate"},{"op":"replace","path":"/spec/strategy/type","value":"Recreate"}]'
  fi
  if [ -n "$lifecycle" ]; then
    kubectl patch deployment synccache --type=json -p \
      "[{\"op\":\"add\",\"path\":\"/spec/template/spec/containers/0/lifecycle\",\"value\":$lifecycle}]"
  fi
  kubectl rollout status deployment/synccache --timeout=180s
  args="\"-tolerate-undone-pairs\",$args${DRIVER_ARGS:+,$DRIVER_ARGS}"
  sed -e "s|@IMAGE@|$image|" -e "s|@ARGS@|[\"-shape=$1\",\"-commit=$commit\",$args]|" "$here/driver.yaml" | kubectl apply -f -
  nohup bash "$0" sample "$1" >/dev/null 2>&1 &
}

active() { [ "$(kubectl get job driver -o jsonpath='{.status.active}')" = 1 ] || [ -z "$(kubectl get job driver -o jsonpath='{.status.conditions[*].type}')" ]; }

wait_for_driver() {
  limit=$((SECONDS + $1))
  while active; do
    [ "$SECONDS" -lt "$limit" ] || return 1
    kubectl wait --for=condition=complete --timeout=20s job/driver >/dev/null 2>&1 || true
  done
}

# Sample what shares the machine, so that each number can say what load it ran under.
sample() {
  mkdir -p "$out"
  while active; do
    { date -u +%FT%TZ; uptime; docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}'; echo; } >>"$out/$1.load.log"
    sleep 30
  done
}

save() {
  mkdir -p "$out"
  {
    echo "date $(date -u +%FT%TZ)"
    echo "commit $(git -C "$root" rev-parse HEAD)"
    echo "strategy $(kubectl get deployment synccache -o jsonpath='{.spec.strategy}')"
    echo "grace $(kubectl get deployment synccache -o jsonpath='{.spec.template.spec.terminationGracePeriodSeconds}')"
    echo "args $(kubectl get deployment synccache -o jsonpath='{.spec.template.spec.containers[0].args}')"
    echo "driver args $(kubectl get job driver -o jsonpath='{.spec.template.spec.containers[0].args}')"
    kubectl version | sed 's/^/kubernetes /'
    kind version | sed 's/^/kind /'
    kubectl get nodes --no-headers | sed 's/^/node /'
    echo "job $(kubectl get job driver -o jsonpath='{.status.conditions[*].type}')"
    echo "job started $(kubectl get job driver -o jsonpath='{.status.startTime}')"
    echo "driver ended $(kubectl get pods -l job-name=driver -o jsonpath='{.items[0].status.containerStatuses[0].state.terminated.reason} {.items[0].status.containerStatuses[0].state.terminated.finishedAt}')"
    kubectl get events -A --field-selector reason=SystemOOM --no-headers \
      -o custom-columns=TIME:.lastTimestamp,MESSAGE:.message | sort -u | sed 's/^/vm oom /'
    kubectl logs job/driver
  } >"$out/$1.log"
}

case "${1:-}" in
  up) up ;;
  image) build_image ;;
  start) start "$2" ;;
  wait) wait_for_driver "$2" ;;
  sample) sample "$2" ;;
  save) save "$2" ;;
  trial) start "$2"; wait_for_driver 7200; save "$2" ;;
  down) kind delete cluster --name "$cluster" --kubeconfig "$KUBECONFIG" ;;
  *) sed -n '2,10p' "$0"; exit 2 ;;
esac
