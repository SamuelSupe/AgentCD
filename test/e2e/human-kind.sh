# Sourced by run.sh for the disposable human-approval suites only.
prepare_human_kind() {
  local dir=$1
  [[ $dir == /* ]]
  export AGENTCD_HUMAN_TOKEN_FILE="$dir/human-token" AGENTCD_HUMAN_PREFIXES=e2e-human:
  (
    umask 077
    openssl rand -hex 32 > "$AGENTCD_HUMAN_TOKEN_FILE"
    printf '%s,e2e-human:reviewer,e2e-reviewer\n' "$(cat "$AGENTCD_HUMAN_TOKEN_FILE")" > "$dir/human-tokens.csv"
    # Use the real Kubernetes TokenReview path. The synthetic reviewer has
    # no Kubernetes RBAC grants and is scoped to this test API server.
    cat > "$dir/human-kind.yaml" <<YAML
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
- role: control-plane
  extraMounts:
  - hostPath: "$dir/human-tokens.csv"
    containerPath: /etc/kubernetes/e2e-tokens.csv
    readOnly: true
  kubeadmConfigPatches:
  - |
    kind: ClusterConfiguration
    apiServer:
      extraArgs:
        token-auth-file: /etc/kubernetes/e2e-tokens.csv
        api-audiences: https://kubernetes.default.svc.cluster.local,agentcd
      extraVolumes:
      - name: e2e-tokens
        hostPath: /etc/kubernetes/e2e-tokens.csv
        mountPath: /etc/kubernetes/e2e-tokens.csv
        readOnly: true
        pathType: File
YAML
  )
}
