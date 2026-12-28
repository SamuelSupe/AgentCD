#!/usr/bin/env bash
set -euo pipefail
test "$(kubectl config current-context)" = "${AGENTCD_E2E_CONTEXT:?use a disposable agentcd Kind cluster}"
[[ $AGENTCD_E2E_CONTEXT == kind-agentcd-test-* ]]
crds=${AGENTCD_GATEWAY_CRDS:-}
if [[ -z $crds ]]; then
  crds=$(mktemp)
  trap 'rm -f "$crds"' EXIT
  curl --connect-timeout 10 --fail --location --retry 2 --max-time 90 --silent --show-error \
    https://github.com/kubernetes-sigs/gateway-api/releases/download/v1.3.0/standard-install.yaml -o "$crds"
fi
echo "78796d5c51450fc55d8dc8092ba8137f8c807982d7508d7875d5c537a24082b9  $crds" | sha256sum -c -
kubectl apply --server-side -f "$crds"
kubectl wait --for=condition=Established crd/httproutes.gateway.networking.k8s.io --timeout=60s
kubectl apply -f test/e2e/gateway.yaml
if ! kubectl -n shop get deployment test-ingress -o jsonpath='{.spec.template.spec.containers[0].args}' | grep -q providers.kubernetesgateway; then
  kubectl -n shop patch deploy test-ingress --type=json -p='[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--providers.kubernetesgateway=true"},{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--providers.kubernetesgateway.namespaces=shop"}]'
fi
kubectl -n shop rollout status deploy/test-ingress --timeout=90s
kubectl -n shop wait --for=condition=Programmed gateway/shop-http --timeout=60s
