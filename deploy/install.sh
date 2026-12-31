#!/usr/bin/env bash
set -euo pipefail
if [[ -n ${AGENTCD_TLS_CERT:-} && $AGENTCD_TLS_CERT != /* ]]; then
  AGENTCD_TLS_CERT="$PWD/$AGENTCD_TLS_CERT"
fi
if [[ -n ${AGENTCD_TLS_KEY:-} && $AGENTCD_TLS_KEY != /* ]]; then
  AGENTCD_TLS_KEY="$PWD/$AGENTCD_TLS_KEY"
fi
cd "$(dirname "$0")"
: "${AGENTCD_IMAGE:?set AGENTCD_IMAGE to an image available to the target cluster}"
: "${AGENTCD_CLUSTER_ID:?set a stable, unique AGENTCD_CLUSTER_ID}"
retention=${AGENTCD_RETENTION:-720h}
ttl=${AGENTCD_JOB_TTL:-86400}
maintenance=${AGENTCD_MAINTENANCE_INTERVAL:-1h}
notification_secrets_dir=${AGENTCD_NOTIFICATION_SECRETS_DIR:-}
notification_allowed_hosts=${AGENTCD_NOTIFICATION_ALLOWED_HOSTS:-}
human_prefixes=${AGENTCD_HUMAN_PREFIXES:-}
human_groups=${AGENTCD_HUMAN_GROUPS:-}
[[ $maintenance =~ ^([5-9]|[1-9][0-9]+)s$ || $maintenance =~ ^[1-9][0-9]*[mh]$ ]] || { echo "Use a maintenance interval of at least 5s" >&2; exit 1; }
[[ $AGENTCD_IMAGE =~ ^[a-zA-Z0-9._:/@-]+$ && $AGENTCD_CLUSTER_ID =~ ^[a-zA-Z0-9._-]+$ ]] || { echo "Invalid image or cluster ID" >&2; exit 1; }
[[ $retention =~ ^[1-9][0-9]*[hms]$ && $ttl =~ ^[0-9]+$ ]] || { echo "Use a positive duration such as 720h and an integer Job TTL in seconds" >&2; exit 1; }
if [[ -n $notification_secrets_dir ]]; then
  [[ $notification_secrets_dir =~ ^/[a-zA-Z0-9._/-]+$ && $notification_secrets_dir != *..* ]] || { echo "Invalid AGENTCD_NOTIFICATION_SECRETS_DIR" >&2; exit 1; }
fi
if [[ -n $notification_allowed_hosts ]]; then
  [[ $notification_allowed_hosts =~ ^[a-zA-Z0-9.,:_-]+$ ]] || { echo "Invalid AGENTCD_NOTIFICATION_ALLOWED_HOSTS" >&2; exit 1; }
fi
if [[ -n $human_prefixes ]]; then
  [[ $human_prefixes =~ ^[a-zA-Z0-9.,:_/@-]+$ ]] || { echo "Invalid AGENTCD_HUMAN_PREFIXES" >&2; exit 1; }
fi
if [[ -n $human_groups ]]; then
  [[ $human_groups =~ ^[a-zA-Z0-9.,:_/@-]+$ ]] || { echo "Invalid AGENTCD_HUMAN_GROUPS" >&2; exit 1; }
fi
if [[ -n ${AGENTCD_TLS_CERT:-} || -n ${AGENTCD_TLS_KEY:-} ]]; then
  [[ -s ${AGENTCD_TLS_CERT:-} && -s ${AGENTCD_TLS_KEY:-} ]] || { echo "Provide both TLS files" >&2; exit 1; }
fi
printf 'Kubernetes context %s, cluster ID %s\n' "$(kubectl config current-context)" "$AGENTCD_CLUSTER_ID"
kubectl apply -f crds.yaml
kubectl wait --for=condition=Established -f crds.yaml --timeout=90s
kubectl apply -f rbac.yaml
if [[ -n ${AGENTCD_TLS_CERT:-} ]]; then
  kubectl -n agentcd create secret tls agentcd-tls --cert="$AGENTCD_TLS_CERT" --key="$AGENTCD_TLS_KEY" --dry-run=client -o yaml |
    kubectl apply --server-side --field-manager=agentcd-install -f -
else
  kubectl -n agentcd get secret agentcd-tls -o name >/dev/null
fi
registry_config=
if [[ ${AGENTCD_REGISTRY:-0} == 1 ]]; then
  kubectl -n agentcd get secret agentcd-registry -o name >/dev/null
  registry_config=/registry/sources.json
fi
event_config=
if [[ ${AGENTCD_EVENT_WEBHOOK:-0} == 1 ]]; then
  kubectl -n agentcd get secret agentcd-event-webhook -o name >/dev/null
  event_config=/event-webhook/destination.json
fi
if [[ ${AGENTCD_NOTIFICATION_SECRETS:-0} == 1 ]]; then
  kubectl -n agentcd create rolebinding agentcd-notification-secrets \
    --role=agentcd-notification-secrets --serviceaccount=agentcd:agentcd \
    --dry-run=client -o yaml | kubectl apply -f -
fi
sed -e "s|-registry-config=\$|-registry-config=$registry_config|" \
    -e "s| -event-webhook-config=\$| -event-webhook-config=$event_config|" \
    -e "s| -notification-secrets-dir=\$| -notification-secrets-dir=$notification_secrets_dir|" \
    -e "s| -notification-allowed-hosts=\$| '-notification-allowed-hosts=$notification_allowed_hosts'|" \
    -e "s| -human-prefixes=\$| '-human-prefixes=$human_prefixes'|" \
    -e "s| -human-groups=\$| '-human-groups=$human_groups'|" \
    -e "s|image: agentcd:dev|image: $AGENTCD_IMAGE|" \
    -e "s|-cluster-id=local|-cluster-id=$AGENTCD_CLUSTER_ID|" \
    -e "s|-request-retention=720h|-request-retention=$retention|" \
    -e "s|-maintenance-interval=1h|-maintenance-interval=$maintenance|" \
    -e "s|-job-ttl=86400|-job-ttl=$ttl|" server.yaml | kubectl apply -f -
kubectl -n agentcd rollout status deployment/agentcd --timeout=150s
# Kubernetes can report the rollout complete while the last old Pod is
# terminating and still holds the Lease. Readiness from the standby's last
# probe can outlive a leadership change, so check the Service endpoints over
# two probe intervals before handing the installation back to the caller.
stable_holder=
since=0
for _ in {1..90}; do
  holder=$(kubectl -n agentcd get lease agentcd-leader -o jsonpath='{.spec.holderIdentity}')
  IFS=/ read -r ip pod term <<<"$holder"
  if [[ -n $ip && $pod == agentcd-* && -n $term ]]; then
    state=$(kubectl -n agentcd get pod "$pod" --ignore-not-found -o jsonpath='{.metadata.deletionTimestamp}{.status.podIP}/{.status.conditions[?(@.type=="Ready")].status}')
    endpoints=$(kubectl -n agentcd get endpointslice -l kubernetes.io/service-name=agentcd \
      -o jsonpath='{range .items[*].endpoints[?(@.conditions.ready==true)]}{.targetRef.name}{"\n"}{end}')
    if [[ $state == "$ip/True" ]] && grep -Fxq "$pod" <<<"$endpoints"; then
      if [[ $holder != "$stable_holder" ]]; then
        stable_holder=$holder
        since=$SECONDS
      elif (( SECONDS - since >= 5 )); then
        nodes=$(kubectl -n agentcd get pods -l app.kubernetes.io/name=agentcd \
          -o go-template='{{range .items}}{{if not .metadata.deletionTimestamp}}{{.spec.nodeName}}{{"\n"}}{{end}}{{end}}' | sort -u)
        if [[ $nodes != *$'\n'* ]]; then
          echo "Both replicas share one node. Node failover requires two eligible nodes and a rollout." >&2
        fi
        echo "AgentCD controller elected $pod"
        exit 0
      fi
    else
      stable_holder=
    fi
  else
    stable_holder=
  fi
  sleep 1
done
echo "No ready AgentCD leader. Check the Lease and controller logs." >&2
exit 1
