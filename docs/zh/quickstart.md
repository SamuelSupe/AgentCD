# 在本地完成首次发布

先在[浏览器演示](https://samuelsupe.github.io/AgentCD/zh/#demo)体验灰度与回退，或按本页在一次性 Kind 集群中真实发布 `shop/catalog`。示例用模拟订单服务返回的配置和受理率练习决策，浏览器演示不会访问集群。

## 准备环境

在 Linux 中准备 Git、Go 1.27.5 或更高版本、GNU Make、Bash、Docker、Kind、kubectl、OpenSSL、curl、jq、Python 3.9 或更高版本。macOS 上可用 `orb -m ubuntu` 进入 OrbStack 的 Ubuntu。首次运行需要获取 Go 模块、Gateway API 清单和容器镜像。已有集群的安装请看[安装指南](operations.md)。

```bash
git clone --branch v1.1.2 --depth 1 https://github.com/SamuelSupe/AgentCD.git
cd AgentCD
make demo-agent
```

在同一 Linux 终端执行末尾打印的 `source .../env.sh`，保留脚本打印的专属删除命令。环境文件设置受限身份、服务地址和私有请求目录。另一个终端也可重新加载该文件刷新演示令牌。仅在一次性演示环境使用此身份。

## 发现应用并预览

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

`shop/catalog` 按 25%、50%、100% 灰度。`shop/shipping` 使用蓝绿切换。空应用首发直接进入 100% 门禁。演示使用本地可变标签，预计出现 `MUTABLE_IMAGE` 提醒。正式环境固定摘要。查看预览的变更、风险、回退权限和稳定版。到此为止没有提交发布。

## 提交与等待

仅在确认该空应用允许首发 v1 后，提交同一份预览。

```bash
jq -e 'select(.allowed) | {target,releaseVersion:.release.candidate.version,previewDigest}' \
  "$work/plan.json" > "$work/release.json" &&
  agentctl release submit -f "$work/release.json" --external-task-id demo/catalog/1 > "$work/receipt.json" &&
  run=$(jq -er .runId "$work/receipt.json") &&
  agentctl run context "$run" --until action --wait-seconds 30 > "$work/context.json"
jq '{runId,stage,configuredTrafficPercent,stageReadyAt,decisionDeadline,actions}' "$work/context.json"
```

保留 `receipt.json` 中的 `requestId` 和 `runId`。若没有收到回执，先按[原请求恢复](api.md#响应丢失或本机记录缺失)。超时可重复最后的查询。看到 `stageReadyAt`、`review100` 和可执行的 `run_decide` 后再采样。示例决策时限为 300 秒，期间候选版本已经可以收到流量。

## 从外部核对并决策

以下命令由外部调用者直接访问演示入口，只适用于这个一次性样例。核对一次模拟响应，留存原始样本，并以摘要作为引用。生产环境应在独立观测平台核对样本量、错误率、延迟和业务目标，保存可追溯报告。

```bash
curl -fsS --retry 3 -H 'Host: catalog.test' \
  "${AGENTCD_DEMO_URL%/orders}/catalog" > "$work/sample.json" &&
jq -e '.simulated and .version=="v1" and .config=="catalog-v1"
       and .orderAcceptance >= 0.99' "$work/sample.json" &&
ref="demo/sha256/$(sha256sum "$work/sample.json" | cut -d" " -f1)" &&
reason="Demo v1 returned catalog-v1 and met the synthetic acceptance target"
```

只有上一步返回 `true` 且本次证据仍有效时才继续。下例重新读取上下文，核对原门禁和动作参数，避免把旧证据提交到下一阶段。若核对失败，停止并重新评估。需要拒绝时见[回退示例](progressive-delivery.md#拒绝并回退)。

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

## 确认结果

```bash
agentctl run context "$run" --until finished --wait-seconds 30 > "$work/final.json"
jq '{finished,timedOut,outcome}' "$work/final.json"
agentctl release history "$app"
agentctl app inspect "$app" --view live
```

若 `timedOut=true`，再等一次。预期 `finished=true`、`deliveryOutcome=Promoted`、`stableVersion=v1`。`resourceVerification` 是资源核验结果，`businessVerdict` 来自刚才的外部声明。随后可练习[连续多版本发布和回退](applications.md)或[跨会话续办](autonomy.md)。

## 连接 Agent 并清理

```bash
agentctl skill list
agentctl skill get cli
agentctl skill get mcp
agentctl schema run_decide
```

让宿主通过标准输入输出启动 `agentctl mcp`。参见 [MCP 接入](api.md#mcp-接入)。结束后执行搭建时打印的 `kind delete cluster` 完整命令，核对集群名和专用 kubeconfig。演示集群会保留到显式删除。按自己的保留策略处置本地证据和演示目录。
