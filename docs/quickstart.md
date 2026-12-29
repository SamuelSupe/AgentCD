# Your first release

Try the [interactive demo](https://samuelsupe.github.io/AgentCD/#demo) without a cluster, or follow this guide to deploy `shop/catalog` on a disposable Kind cluster. The service returns simulated orders and configuration data so you can practice a gate decision.

## Prepare the environment

Use Linux with Git, Go 1.27.5 or later, GNU Make, Bash, Docker, Kind, kubectl, OpenSSL, curl, jq and Python 3.9+. On macOS you can enter an OrbStack Ubuntu machine with `orb -m ubuntu`. Initial setup downloads Go modules, Gateway API manifests and container images. For an existing cluster, see [installation](operations.md).

```bash
git clone --branch v1.1.4 --depth 1 https://github.com/SamuelSupe/AgentCD.git
cd AgentCD
make demo-agent
```

In the same Linux shell, run the printed `source .../env.sh` command and save the cluster-specific cleanup command. The file sets a scoped identity, service URL and private request directory. Source it again to refresh the demo token in a new shell. Keep this identity in the disposable environment.

## Discover and preview

```bash
umask 077
work=$(mktemp -d)
app=shop/catalog
agentctl identity get
agentctl app list
agentctl app inspect "$app"
agentctl artifact list "$app"
agentctl release plan "$app" --release-version v1 > "$work/plan.json"
jq '{allowed,findings,impacts,release,previewDigest}' "$work/plan.json"
```

`shop/catalog` uses 25%, 50% and 100% canary stages. `shop/shipping` uses blue-green delivery. An empty application starts with a single 100% gate. Expect a `MUTABLE_IMAGE` warning for local demo tags. Pin production images by digest. Check changes, risk, recovery permissions and the stable baseline. The preview leaves the cluster unchanged.

## Submit and wait

Only after reviewing the first v1 deployment to an empty target, submit the same preview.

```bash
jq -e 'select(.allowed) | {target,releaseVersion:.release.candidate.version,previewDigest}' \
  "$work/plan.json" > "$work/release.json" &&
  agentctl release submit -f "$work/release.json" --external-task-id demo/catalog/1 > "$work/receipt.json" &&
  run=$(jq -er .runId "$work/receipt.json") &&
  agentctl run context "$run" --until action --wait-seconds 30 > "$work/context.json"
jq '{runId,stage,configuredTrafficPercent,stageReadyAt,decisionDeadline,actions}' "$work/context.json"
```

Keep `requestId` and `runId` from `receipt.json`. For a missing receipt [recover the original request](api.md#lost-response-or-missing-local-record). Repeat just the query on a timeout. Wait for `stageReadyAt`, `review100` and an available `run_decide` action before sampling. The example has a 300-second decision deadline. Traffic can already reach the candidate.

## Verify externally and decide

Run the following probe from your own shell against the disposable demo only. It checks one simulated response, saves that sample and refers to it by digest. In production, use an independent platform to evaluate volume, errors, latency and business goals and retain the report there.

```bash
curl -fsS --retry 3 -H 'Host: catalog.test' \
  "${AGENTCD_DEMO_URL%/orders}/catalog" > "$work/sample.json" &&
jq -e '.simulated and .version=="v1" and .config=="catalog-v1"
       and .orderAcceptance >= 0.99' "$work/sample.json" &&
ref="demo/sha256/$(sha256sum "$work/sample.json" | cut -d" " -f1)" &&
reason="Demo v1 returned catalog-v1 and met the synthetic acceptance target"
```

Continue only if the check returned `true` and the evidence is still valid. The example refreshes context and compares the original gate and arguments before submitting. Stop and reassess if they changed. For rejection see the [rollback example](progressive-delivery.md#reject-and-roll-back).

```bash
agentctl run context "$run" > "$work/current.json" &&
jq -e --slurpfile seen "$work/context.json" --arg reason "$reason" --arg ref "$ref" '
  def gate: {cluster,target,runId,appliedRevision,controlEpoch,stage,stageReadyAt,decisionDeadline};
  select(.stageReadyAt and (gate == ($seen[0] | gate))) |
  .actions[] | select(.tool=="run_decide" and (.choices | index("continue"))) |
  select(.arguments as $a | any($seen[0].actions[]; .arguments == $a)) |
  .arguments + {decision:"continue",businessVerdict:"Passed",reason:$reason,evidenceRefs:[$ref]}' \
  "$work/current.json" > "$work/decision.json" &&
  agentctl run decide "$run" -f "$work/decision.json"
```

## Confirm the outcome

```bash
agentctl run context "$run" --until finished --wait-seconds 30 > "$work/final.json"
jq '{finished,timedOut,outcome}' "$work/final.json"
agentctl release history "$app"
agentctl app inspect "$app" --view live
```

If `timedOut=true`, repeat the wait. Expect `finished=true`, `deliveryOutcome=Promoted` and `stableVersion=v1`. `resourceVerification` reports the Kubernetes checks. `businessVerdict` records your external assertion. Continue with [successive releases and rollback](applications.md) or [cross-session work](autonomy.md).

## Connect an agent and clean up

```bash
agentctl skill list
agentctl skill get cli
agentctl skill get mcp
agentctl schema run_decide
```

Configure your host to start `agentctl mcp` over stdio. See [MCP integration](api.md#mcp-integration). When finished, run the complete `kind delete cluster` command printed during setup. Verify the name and dedicated kubeconfig. The cluster persists until you remove it. Handle local evidence and demo files under your own retention policy.
