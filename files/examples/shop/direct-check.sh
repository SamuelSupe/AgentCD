set -eu
kubectl -n "$AGENTCD_NAMESPACE" get deployment orders -o jsonpath='{.spec.replicas}'
