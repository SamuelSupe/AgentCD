# Sourced by the disposable Kind test runner. Use the upstream installation,
# excluding the two optional components for notifications and external login.
manifest="$work/argocd.yaml"
if [[ -n ${AGENTCD_ARGO_MANIFEST:-} ]]; then
  cp "$AGENTCD_ARGO_MANIFEST" "$manifest"
else
  curl -fsSL --retry 3 --max-time 120 https://raw.githubusercontent.com/argoproj/argo-cd/v3.6.7/manifests/install.yaml -o "$manifest"
fi
echo "d66136c93d0bb5af563e5dc784dfdf1276e13a2e2dbcd559454c84ebebcfbb04  $manifest" | sha256sum -c -
for image in quay.io/argoproj/argocd:v3.6.7 public.ecr.aws/docker/library/redis:8.10.1-alpine; do
  docker_local image inspect "$image" >/dev/null 2>&1 || docker_local pull "$image"
  load_image "$main" "$image"
done
kubectl create namespace argocd
kubectl -n argocd apply --server-side -f "$manifest"
kubectl -n argocd scale deployment argocd-notifications-controller argocd-dex-server --replicas=0
for svc in statefulset/argocd-application-controller deployment/argocd-applicationset-controller \
           deployment/argocd-redis deployment/argocd-repo-server deployment/argocd-server; do
  kubectl -n argocd rollout status "$svc" --timeout=180s
done
