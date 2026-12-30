#!/usr/bin/env bash
# Run inside a local Linux environment with an isolated Docker engine.
set -euo pipefail
cd "$(dirname "$0")/../.."
source scripts/docker.sh
export PATH="$PWD/bin:$PATH" PYTHONDONTWRITEBYTECODE=1
: "${VERSION:=1.1.6}"
: "${IMAGE:=agentcd:$VERSION}"
export VERSION IMAGE
artifact_case=
installer=deploy/install.sh
initial_image=$IMAGE
if [[ ${AGENTCD_TEMPLATE_RECONCILE:-0} == 1 || ${AGENTCD_EXEC_STARTUP:-0} == 1 ]]; then
  artifact_case=reconcile_template
  old_version=1.1.3
  if [[ ${AGENTCD_EXEC_STARTUP:-0} == 1 ]]; then
    artifact_case=exec_startup
    old_version=1.1.4
  fi
  if [[ -n ${AGENTCD_OLD_ROOT:-} || -n ${AGENTCD_OLD_IMAGE:-} ]]; then
    installer="${AGENTCD_OLD_ROOT:?Set the unpacked previous release directory}/deploy/install.sh"
    initial_image=${AGENTCD_OLD_IMAGE:?Set the previous controller image}
    [[ $installer == /* && -f $installer && $initial_image != "$IMAGE" ]]
    [[ $("$AGENTCD_OLD_ROOT/bin/agentctl" version) == "$old_version" ]]
    docker_local image inspect "$initial_image" >/dev/null
  fi
elif [[ ${AGENTCD_REBASELINE:-0} == 1 ]]; then
  artifact_case=rebaseline
fi
if [[ ${AGENTCD_PLATFORM:-0} == 1 || ${AGENTCD_AUTONOMY:-0} == 1 ]]; then
  for binary in "${AGENTCD_OTELCOL_BIN:?Set path to otelcol}" "${AGENTCD_REGISTRY_BIN:?Set path to distribution registry}"; do
    [[ "$binary" == /* && -x "$binary" ]] || { echo "An absolute executable path is required for $binary" >&2; exit 1; }
  done
fi
if [[ ${AGENTCD_MAINTENANCE:-0} == 1 || ${AGENTCD_BUNDLE:-0} == 1 || ${AGENTCD_ARGO:-0} == 1 ]]; then
  [[ ${AGENTCD_REGISTRY_BIN:?Set path to distribution registry} == /* && -x "$AGENTCD_REGISTRY_BIN" ]]
fi
human_case=
if [[ ${AGENTCD_ARGO:-0} == 1 ]]; then
  human_case=argocd
elif [[ ${AGENTCD_STATEFUL:-0} == 1 ]]; then
  human_case=stateful
elif [[ ${AGENTCD_BUNDLE:-0} == 1 ]]; then
  human_case=bundle
elif [[ ${AGENTCD_REPLACEMENT:-0} == 1 || ${AGENTCD_ENVIRONMENT:-0} == 1 || ${AGENTCD_SCALING:-0} == 1 ]]; then
  human_case=replacement
fi
kind_bin=$(command -v kind)
kubectl_bin=$(command -v kubectl)
node_image=${AGENTCD_KIND_IMAGE:-kindest/node:v1.34.0}
base=agentcd-test-$(date -u +%H%M%S)-$$
work=$(mktemp -d "${AGENTCD_E2E_DIR:-/tmp}/agentcd-kinds.XXXXXXXX")
work=$(realpath "$work")
chmod 700 "$work"
echo "Artifacts $work"
created=()
kind_local() { "${ENGINE[@]}" "$kind_bin" "$@"; }
cleanup() {
  rc=$?
  trap - EXIT
  if [[ ${AGENTCD_KEEP_CLUSTERS:-0} == 1 ]]; then
    printf 'Retained disposable test clusters in %s\n' "$work"
  else
    for name in "${created[@]}"; do
      kind_local delete cluster --name "$name" --kubeconfig "$work/$name/kubeconfig" ||
        kind_local delete cluster --name "$name" --kubeconfig "$work/$name/kubeconfig" || rc=1
      rm -f "$work/$name"/{server.key,token,denied,backup,kubeconfig}
    done
    rm -f "$work"/{human-token,human-tokens.csv}
  fi
  exit "$rc"
}
trap cleanup EXIT

load_image(){
  local tag=$2 node nodes=("$1-control-plane")
  if [[ ${AGENTCD_NODE_FAILURE:-0} == 1 || ( ${AGENTCD_AUTONOMY:-0} == 1 && $tag == "$IMAGE" ) ]]; then nodes=("$1-worker" "$1-worker2"); fi
  for node in "${nodes[@]}"; do
    docker_local save "$tag" | docker_local exec -i "$node" ctr -n k8s.io images import --digests - >/dev/null
  done
}
pin_image(){
  local node="$1-control-plane" tag=$2 digest pinned
  digest=$(docker_local exec "$node" ctr -n k8s.io images ls | awk -v tag="docker.io/library/$tag" '$1==tag {print $3}')
  [[ $digest == sha256:* ]]
  pinned="docker.io/library/${tag%:*}@$digest"
  docker_local exec "$node" ctr -n k8s.io images tag "docker.io/library/$tag" "$pinned" >/dev/null
  printf '%s' "$pinned"
}
select_cluster(){
  local dir="$work/$1"
  export KUBECONFIG="$dir/kubeconfig" AGENTCD_E2E_CONTEXT="kind-$1"
  export AGENTCD_SERVER="https://$(cat "$dir/ip"):30443" AGENTCD_CA="$dir/server.crt"
  export AGENTCD_TOKEN_FILE="$dir/token" AGENTCD_STATE_DIR="$dir/requests"
  export AGENTCD_BACKUP_FILE="$dir/backup" AGENTCD_DENIED_FILE="$dir/denied"
}
wait_api(){
  for _ in $(seq 1 80); do
    if timeout 4 agentctl identity get >/dev/null 2>&1; then return; fi
    sleep 0.25
  done
  kubectl -n agentcd logs deployment/agentcd --tail=20
  return 1
}
start_cluster(){
  local name=$1 retention=$2 dir="$work/$1" ip
  local options=()
  if [[ ${AGENTCD_NODE_FAILURE:-0} == 1 ]]; then options=(--config test/e2e/ha-kind.yaml); fi
  if [[ ${AGENTCD_AUTONOMY:-0} == 1 ]]; then options=(--config test/e2e/autonomy-kind.yaml); fi
  if [[ -n $human_case ]]; then options=(--config "$work/human-kind.yaml"); fi
  mkdir -m 700 "$dir"
  if kind_local get clusters 2>/dev/null | grep -Fxq "$name"; then echo "Cluster already exists" >&2;exit 1;fi
  created+=("$name")
  kind_local create cluster --name "$name" --image "$node_image" --kubeconfig "$dir/kubeconfig" --wait 180s "${options[@]}"
  "${ENGINE[@]}" chown "$(id -u):$(id -g)" "$dir/kubeconfig"
  chmod 600 "$dir/kubeconfig"
  if [[ ${AGENTCD_NODE_FAILURE:-0} == 1 || ${AGENTCD_AUTONOMY:-0} == 1 ]]; then
    kubectl --kubeconfig "$dir/kubeconfig" wait --for=condition=Ready node/"$name-worker" node/"$name-worker2" --timeout=120s
  fi
  ip=$(kubectl --kubeconfig "$dir/kubeconfig" get node "$name-control-plane" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}')
  printf '%s' "$ip" > "$dir/ip"
  export NO_PROXY="$ip,localhost,127.0.0.1,${NO_PROXY:-}" no_proxy="$ip,localhost,127.0.0.1,${no_proxy:-}"
  select_cluster "$name"
  load_image "$name" "$IMAGE"
  if [[ $initial_image != "$IMAGE" ]]; then load_image "$name" "$initial_image"; fi
  (umask 077
    openssl req -x509 -nodes -newkey rsa:2048 -keyout "$dir/server.key" -out "$dir/server.crt" -days 7 \
      -subj /CN=agentcd.agentcd.svc -addext "subjectAltName=DNS:agentcd,DNS:agentcd.agentcd.svc,DNS:localhost,IP:127.0.0.1,IP:$ip" 2>/dev/null)
  AGENTCD_TLS_CERT="$dir/server.crt" AGENTCD_TLS_KEY="$dir/server.key" AGENTCD_RETENTION="$retention" \
    AGENTCD_CLUSTER_ID="$name" AGENTCD_IMAGE="$initial_image" bash "$installer"
  kubectl apply -f test/e2e/endpoint.yaml
  kubectl apply -f examples/shop/access.yaml
  (umask 077
    kubectl -n shop create token orders-agent --audience=agentcd --duration=2h > "$dir/token"
    kubectl -n shop create token orders-backup --audience=agentcd --duration=2h > "$dir/backup"
    kubectl -n shop create token default --audience=agentcd --duration=2h > "$dir/denied")
  wait_api
  kubectl version -o json > "$dir/version.json"
  kubectl api-resources > "$dir/resources.txt"
}
run_case(){ python3 "test/e2e/$1.py" "${@:2}" | tee -a "$work/results.jsonl"; }
images=("$node_image")
if [[ -n $human_case ]]; then
  source test/e2e/human-kind.sh
  prepare_human_kind "$work"
  if [[ $human_case == stateful ]]; then images+=(busybox:1.36); fi
elif [[ -n $artifact_case ]]; then
  images+=(busybox:1.36)
elif [[ ${AGENTCD_NODE_FAILURE:-0} != 1 && ${AGENTCD_AUTONOMY:-0} != 1 ]]; then
  images+=(busybox:1.36 traefik:v3.5.4)
fi
if [[ ${AGENTCD_EFFECTS:-0} == 1 ]]; then images+=(python:3.13-alpine); fi
for image in "${images[@]}"; do
  docker_local image inspect "$image" >/dev/null 2>&1 || docker_local pull "$image"
done
main="$base-a"
peer="$base-b"
start_cluster "$main" 720h
if [[ ${AGENTCD_NODE_FAILURE:-0} == 1 ]]; then
  export AGENTCD_RECOVERY_UID
  AGENTCD_RECOVERY_UID=$(kubectl get namespace kube-system -o jsonpath='{.metadata.uid}')
  run_case node_failure
  echo "Node failover acceptance completed. Evidence $work/results.jsonl"
  exit 0
fi
mkdir -p "$work/orders" "$work/tool" "$work/upgrade"
if [[ $human_case == stateful ]]; then
  load_image "$main" busybox:1.36
  export AGENTCD_BUSYBOX_IMAGE AGENTCD_STATEFUL_V2_IMAGE AGENTCD_STATEFUL_V3_IMAGE
  AGENTCD_BUSYBOX_IMAGE=$(pin_image "$main" busybox:1.36)
  # Distinct digests force real ordinal replacement during both releases.
  for v in v2 v3; do
    printf 'FROM busybox:1.36\nENV KV_VERSION=%s\n' "$v" | docker_local build -q -t "agentcd-stateful:$v" -
    load_image "$main" "agentcd-stateful:$v"
  done
  AGENTCD_STATEFUL_V2_IMAGE=$(pin_image "$main" agentcd-stateful:v2)
  AGENTCD_STATEFUL_V3_IMAGE=$(pin_image "$main" agentcd-stateful:v3)
  run_case stateful
  go test -tags=integration -count=1 -v -run '^TestKind' ./internal/executor | tee "$work/kind.log"
  echo "Stateful acceptance completed. Evidence $work/results.jsonl and $work/kind.log"
  exit 0
fi
if [[ -n $artifact_case ]]; then
  # v1 and v2 are fetched by the same immutable loader. v3 is a regular image release.
  for v in v1 v2 v3 v4; do
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=$v" -o "$work/orders/$v" ./examples/orders
  done
  next_image=agentcd-${artifact_case//_/-}:v3
  docker_local build -q -t "$next_image" -f - "$work/orders" <<'DOCKER'
FROM busybox:1.36
COPY --chmod=0555 v3 /orders
DOCKER
  load_image "$main" busybox:1.36
  load_image "$main" "$next_image"
  export AGENTCD_RECOVERY_UID
  AGENTCD_RECOVERY_UID=$(kubectl get namespace kube-system -o jsonpath='{.metadata.uid}')
  run_case "$artifact_case" "$work/orders" "$(pin_image "$main" busybox:1.36)" "$(pin_image "$main" "$next_image")"
  echo "${artifact_case^} acceptance completed. Evidence $work/results.jsonl"
  exit 0
fi
versions=(v1 v2)
if [[ $human_case == argocd ]]; then
  source test/e2e/argocd.sh
elif [[ $human_case == bundle ]]; then
  versions=(v1)
elif [[ ${AGENTCD_AUTONOMY:-0} == 1 ]]; then
  versions+=(v3)
elif [[ ${AGENTCD_DEMO_ONLY:-0} != 1 || ${AGENTCD_APPLICATIONS:-0} == 1 ]]; then
  versions+=(v3 v4 v5 v6 v7)
fi
for v in "${versions[@]}"; do
  CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=$v" -o "$work/orders/orders" ./examples/orders
  docker_local build -q -t "agentcd-orders:$v" -f examples/orders/Dockerfile "$work/orders"
  load_image "$main" "agentcd-orders:$v"
done
if [[ $human_case == argocd ]]; then
  export AGENTCD_RECOVERY_UID
  AGENTCD_RECOVERY_UID=$(kubectl get namespace kube-system -o jsonpath='{.metadata.uid}')
  go test -tags=integration -race -count=2 -run '^TestKindBundle' -v ./internal/controller | tee "$work/kind.log"
  run_case argocd
  echo "Argo CD handoff acceptance completed. Evidence $work/results.jsonl"
  exit 0
fi
if [[ $human_case == replacement ]]; then
  export AGENTCD_RECOVERY_UID
  AGENTCD_RECOVERY_UID=$(kubectl get namespace kube-system -o jsonpath='{.metadata.uid}')
  kubectl apply -f examples/applications/
  if [[ ${AGENTCD_SCALING:-0} != 1 ]]; then run_case environment; fi
  if [[ ${AGENTCD_REPLACEMENT:-0} == 1 ]]; then
    AGENTCD_CI_TEMPLATE_IMAGE=$(pin_image "$main" agentcd-orders:v2)
    export AGENTCD_CI_TEMPLATE_IMAGE
    run_case artifact_template
  fi
  if [[ ${AGENTCD_REPLACEMENT:-0} == 1 || ${AGENTCD_SCALING:-0} == 1 ]]; then
    if [[ -n ${AGENTCD_KEDA_DIR:-} ]]; then
      [[ $AGENTCD_KEDA_DIR == /* && -s $AGENTCD_KEDA_DIR/images && -f $AGENTCD_KEDA_DIR/keda-kind.yaml ]]
      while read -r image; do load_image "$main" "$image"; done < "$AGENTCD_KEDA_DIR/images"
      kubectl apply --server-side -f "$AGENTCD_KEDA_DIR/keda-kind.yaml"
      for name in keda-operator keda-admission keda-metrics-apiserver; do
        kubectl -n keda rollout status deployment/"$name" --timeout=150s
      done
      export AGENTCD_REAL_KEDA=1
    fi
    run_case autoscaling
  fi
  echo "Application replacement acceptance completed. Evidence $work/results.jsonl"
  exit 0
fi
if [[ $human_case == bundle ]]; then
  export AGENTCD_RECOVERY_UID
  AGENTCD_RECOVERY_UID=$(kubectl get namespace kube-system -o jsonpath='{.metadata.uid}')
  kubectl apply -f examples/applications/shipping.yaml
  run_case bundle
  echo "ManifestBundle acceptance completed. Evidence $work/results.jsonl"
  exit 0
fi
if [[ ${AGENTCD_AUTONOMY:-0} == 1 ]]; then
  export AGENTCD_RECOVERY_UID
  AGENTCD_RECOVERY_UID=$(kubectl get namespace kube-system -o jsonpath='{.metadata.uid}')
  run_case autonomy
  echo "Autonomy acceptance completed. Evidence $work/results.jsonl"
  exit 0
fi
if [[ ${AGENTCD_DEMO_ONLY:-0} != 1 ]]; then
  CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=v2 -X main.failHost=canary.orders.test" -o "$work/orders/orders" ./examples/orders
  docker_local build -q -t agentcd-orders:v2-simulated-error -f examples/orders/Dockerfile "$work/orders"
  load_image "$main" agentcd-orders:v2-simulated-error
fi
cp "$kubectl_bin" "$work/tool/kubectl"
docker_local build -q -t agentcd-kubectl:test -f test/e2e/Dockerfile.kubectl "$work/tool"
load_image "$main" agentcd-kubectl:test
AGENTCD_KUBECTL_IMAGE=$(pin_image "$main" agentcd-kubectl:test)
export AGENTCD_KUBECTL_IMAGE
load_image "$main" busybox:1.36
busybox=$(pin_image "$main" busybox:1.36)
grep -Fq "$busybox" examples/shop/access.yaml || { echo "The busybox:1.36 digest differs from the approved fixture" >&2;exit 1; }
load_image "$main" traefik:v3.5.4
kubectl -n shop create secret generic orders-credentials --from-literal=ORDERS_DEMO_KEY=simulated-credential
kubectl apply -f test/e2e/traefik.yaml
kubectl -n shop rollout status deployment/test-ingress --timeout=60s
if [[ ${AGENTCD_DEMO_ONLY:-0} != 1 || ${AGENTCD_WITH_GATEWAY:-0} == 1 ]]; then
  bash test/e2e/enable-gateway.sh
fi
if [[ ${AGENTCD_DEMO_ONLY:-0} != 1 || ${AGENTCD_APPLICATIONS:-0} == 1 ]]; then
  if [[ ${AGENTCD_PLATFORM:-0} == 1 ]]; then
    kubectl create --dry-run=server -f examples/onboarding/shipping.yaml
    "$AGENTCD_OTELCOL_BIN" validate --config=examples/observability/collector.yaml
  fi
  kubectl apply -f examples/applications/
fi
if [[ ${AGENTCD_DEMO_ONLY:-0} == 1 ]]; then
  if [[ ${AGENTCD_APPLICATIONS:-0} != 1 ]]; then python3 test/e2e/demo.py; fi
  env_file="$work/env.sh"
  (
    umask 077
    printf 'export PATH=%q:"$PATH"\n' "$PWD/bin:$(dirname "$kubectl_bin")"
    for var in KUBECONFIG AGENTCD_SERVER AGENTCD_CA AGENTCD_TOKEN_FILE AGENTCD_STATE_DIR AGENTCD_E2E_CONTEXT NO_PROXY no_proxy; do
      printf 'export %s=%q\n' "$var" "${!var}"
    done
    printf 'export AGENTCD_DEMO_URL=%q\n' "http://$(cat "$work/$main/ip"):30080/orders"
    cat <<'REFRESH'
# Keep existing sessions usable while another shell refreshes its identity.
(
  set -e
  umask 077
  next_token=$(mktemp "$AGENTCD_TOKEN_FILE.XXXXXXXX")
  trap 'rm -f "$next_token"' EXIT
  kubectl -n shop create token orders-agent --audience=agentcd --duration=2h > "$next_token"
  test -s "$next_token"
  mv -f "$next_token" "$AGENTCD_TOKEN_FILE"
)
REFRESH
  ) > "$env_file"
  chmod 600 "$env_file"
  AGENTCD_KEEP_CLUSTERS=1
  echo "Demo is ready in the local Kind cluster $main"
  printf 'source %q\n' "$env_file"
  if [[ ${AGENTCD_APPLICATIONS:-0} == 1 ]]; then
    echo 'agentctl app list'
  else
    echo 'agentctl target get shop/orders'
  fi
  printf 'To stop the demo, run  '
  printf '%q ' "${ENGINE[@]}" "$kind_bin" delete cluster --name "$main" --kubeconfig "$work/$main/kubeconfig"
  echo
  exit 0
fi
if [[ ${AGENTCD_HOOKS:-0} == 1 ]]; then
  export AGENTCD_RECOVERY_UID
  AGENTCD_RECOVERY_UID=$(kubectl get namespace kube-system -o jsonpath='{.metadata.uid}')
  run_case hooks
  echo "Lifecycle hook acceptance completed. Evidence $work/results.jsonl"
  exit 0
fi
if [[ ${AGENTCD_EFFECTS:-0} == 1 ]]; then
  load_image "$main" python:3.13-alpine
  run_case effects
  echo "External effects acceptance completed. Evidence $work/results.jsonl"
  exit 0
fi
if [[ ${AGENTCD_PLATFORM:-0} == 1 ]]; then
  export AGENTCD_RECOVERY_UID
  AGENTCD_RECOVERY_UID=$(kubectl get namespace kube-system -o jsonpath='{.metadata.uid}')
  run_case platform_acceptance
  echo "Platform acceptance completed. Evidence $work/results.jsonl"
  exit 0
fi
if [[ ${AGENTCD_MAINTENANCE:-0} == 1 ]]; then
  export AGENTCD_RECOVERY_UID
  AGENTCD_RECOVERY_UID=$(kubectl get namespace kube-system -o jsonpath='{.metadata.uid}')
  run_case maintenance
  echo "Maintenance acceptance completed. Evidence $work/results.jsonl"
  exit 0
fi
if [[ ${AGENTCD_OPERATIONS:-0} == 1 ]]; then
  export AGENTCD_RECOVERY_UID
  AGENTCD_RECOVERY_UID=$(kubectl get namespace kube-system -o jsonpath='{.metadata.uid}')
  run_case availability
  run_case bootstrap_protection
  run_case notifications
  run_case disaster
  if [[ -n ${AGENTCD_ETCDUTL_BIN:-} ]]; then run_case cluster_restore; fi
  run_case scale
  run_case history_restore
  echo "Operations acceptance completed. Evidence $work/results.jsonl"
  exit 0
fi
start_cluster "$peer" 10s
select_cluster "$main"
export AGENTCD_PEER_DIR="$work/$peer"
run_case skills
run_case isolation start
run_case application
run_case progressive
run_case tool_schemas
run_case journey
run_case cross_entry
run_case jobs
run_case disconnect
run_case direct
run_case limits
run_case contract
run_case lifecycle
run_case unattended
if [[ -n ${AGENTCD_PROMETHEUS_BIN:-} ]]; then
  run_case protection
fi
go test -tags=integration -count=1 -v -run '^TestKind' ./internal/controller | tee "$work/kind.log"
select_cluster "$peer"
PYTHONPATH=test/e2e python3 -c 'from leadership import restart_service; restart_service()'
run_case isolation check
# Change the server binary as well as the retention window.
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=$VERSION-upgrade" -o "$work/upgrade/agentcd" ./cmd/agentcd
docker_local build -q -t "agentcd:$VERSION-upgrade" -f deploy/Dockerfile.binary "$work/upgrade"
load_image "$peer" "agentcd:$VERSION-upgrade"
AGENTCD_IMAGE="agentcd:$VERSION-upgrade" AGENTCD_CLUSTER_ID="$peer" AGENTCD_RETENTION=2160h bash deploy/install.sh
wait_api
run_case isolation finish
echo "Acceptance completed. Evidence $work/results.jsonl and $work/kind.log"
