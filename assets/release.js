import { driftRepair } from './drift.js'
import { handoff } from './handoff.js'

export const scenarios = ['normal', 'business', 'timeout', 'drift', 'handoff']

export function operationPath(code) {
  const tool = code.split(' ')[0]
  if (/^(release|run|agent|inbox|app|event)_[a-z_]+$/.test(tool)) return '/docs/api/#' + tool
}

// Route weights describe configuration. Observed requests come from the external platform.
function greenShare({ live, preview, previewWeight }) {
  return (live === 'green' ? 100 - previewWeight : 0) + (preview === 'green' ? previewWeight : 0)
}

export function canInject(scenario, event) {
  return scenario === 'normal' && Boolean(event?.gate)
}

export function release(scenario, t, injectedAt = null) {
  if (scenario === 'drift') {
    const events = driftRepair(t).map(event => ({ ...event, share: greenShare(event.cluster) }))
    return { blue: 'v1', green: 'v2', events }
  }
  const business = scenario === 'business'
  const stable = business ? 'v4' : 'v1'
  const candidate = business ? 'v5' : 'v2'
  const events = []
  // In the sample history v4 follows a rollback to v2, leaving v2 in the idle slot.
  const initial = {
    live: 'blue', preview: business ? 'blue' : null, previewWeight: 0,
    green: business ? 'v2' : null, ready: business ? 2 : 0, configured: false
  }
  let cluster = initial
  let sample = null
  let gate = null
  let phase = t('预览计划', 'Preview')
  const send = (from, to, code, message, options = {}) =>
    events.push({ from, to, code, message, phase, cluster, share: greenShare(cluster), sample, gate, ...options })
  const request = (code, message, options) => send('agent', 'cd', code, message, options)
  const reply = (code, message, options) => send('cd', 'agent', code, message, options)
  const query = message => send('agent', 'metrics', 'Query', message)
  const result = (code, message, options) => send('metrics', 'agent', code, message, options)
  function change(patch, code, message, response = false) {
    cluster = { ...cluster, ...patch }
    if (response) send('cluster', 'cd', code, message)
    else send('cd', 'cluster', code, message)
  }

  request('release_plan', t(
    `核对集群和应用后，我要预览 ${candidate} 的变更、灰度步骤和回退范围。`,
    `I checked the cluster and application. Show me the changes, stages and rollback scope for ${candidate}.`))
  reply('allowed=true', t('允许发布。计划包含 25%、50%、100% 三道门禁。请使用本次预览的 previewDigest。',
    'Plan allowed. The canary has gates at 25%, 50% and 100%. Use this previewDigest to confirm it.'))
  phase = t('提交发布', 'Submit')
  request('release_submit', t(`我已核对计划，使用原摘要提交 ${candidate}，并保留请求编号。`,
    `I reviewed the plan. Submit ${candidate} with its original digest and save the request ID.`))
  reply('runId', t('发布已受理。用 runId 等待决策或干预，响应丢失时按原请求编号查询。',
    'Release accepted. Use the run ID to wait for action. Recover a lost receipt by request ID.'))
  phase = t('部署候选', 'Deploy')
  change({ green: candidate, ready: 0, configured: true }, 'Deployment', t(
    `写入 catalog-${candidate} 配置，在绿槽启动两个 ${candidate} Pod。蓝槽保持 100% 路由权重。`,
    `Apply catalog-${candidate} and start two ${candidate} Pods in green. The route still points entirely to blue.`))
  change({ ready: 2, preview: 'green' }, 'catalog-preview', t(
    `两个 ${candidate} Pod 均已就绪。预览 Service 选择绿槽，端点检查通过。`,
    `Both ${candidate} Pods are ready. The preview Service selects green and endpoint checks passed.`), true)

  function verify(version, outcome) {
    const restored = outcome === 'Restored'
    phase = restored ? t('已恢复', 'Restored') : t('已转正', 'Promoted')
    reply('run_context', t(
      `任务结束。deliveryOutcome=${outcome}，稳定版 ${version}，资源核验通过。`,
      `Run finished. deliveryOutcome=${outcome}. Stable version ${version} passed resource verification.`), { outcome })
    request('app_inspect · live', t('请核对稳定版记录和实际部署的镜像、配置及端点。',
      'Check the recorded stable version against the live image, configuration and endpoints.'), { outcome })
    reply('stableVerified=true', t(`稳定版 ${version} 与受管资源一致。请在外部核实业务表现。`,
      `Managed resources match stable ${version}. Verify business performance externally.`), { outcome })
    query(t(`请检查入口实际收到的版本和 ${version} 的订单接受率。`,
      `Check which version served requests at the entry point and measure order acceptance for ${version}.`))
    sample = { rate: 0, latency: 137, acceptance: 99.9, version }
    result('External check', t(
      `复核窗口内的样本全部来自 ${version}，订单接受率为 99.9%。${restored ? '业务已恢复。' : '本次发布达到目标。'}`,
      `All sampled requests reached ${version} with 99.9% acceptance. ${restored ? 'Business performance recovered.' : 'The rollout met its goal.'}`),
      { outcome })
  }

  function restore() {
    gate = null
    phase = t('回退中', 'Rolling back')
    change({ live: 'blue', previewWeight: 0 }, 'HTTPRoute', t(
      `路由恢复为正式 Service，蓝槽 ${stable} 权重为 100%。核验端点，等待排空后再处理绿槽。`,
      `Route 100% to the primary Service on blue ${stable}. Verify endpoints and wait for the drain before changing green.`))
    change({ ...initial, configured: true }, 'Deployment', business
      ? t('预览 Service 重新指向蓝槽，绿槽恢复到 v2。保留 catalog-v5 配置。',
        'Preview selects blue again. Green is back on v2. ConfigMap catalog-v5 is retained.')
      : t('本次新建的预览 Service 和绿槽已移除。保留 catalog-v2 配置。',
        'Removed the newly created preview Service and green Deployment. ConfigMap catalog-v2 is retained.'), true)
    verify(stable, 'Restored')
  }

  function refresh() {
    request('run_context', t('我已在外部保存报告。请刷新门禁、控制代次和截止时间。', 'I saved the report externally. Refresh the gate, control epoch and deadline.'))
    reply('run_context', t(`${gate} 仍有效。版本和控制代次未变，请使用当前动作参数。`,
      `${gate} is still open. The revision and control epoch match. Use the current action arguments.`))
  }

  function rollout() {
    for (const [weight, latency] of [[25,128],[50,142],[100,158]]) {
      phase = t(`灰度 ${weight}%`, `${weight}% canary`)
      sample = null
      change({ previewWeight: weight }, 'HTTPRoute', t(
        `预览 Service 的配置权重为 ${weight}%，正式 Service 仍选择蓝槽。等待网关和后端就绪。`,
        `Set the preview weight to ${weight}%. The primary Service still selects blue. Wait for the Gateway and backends.`))
      gate = 'review' + weight
      reply('run_context', t(
        `入口已接受路由，后端就绪。${gate} 等待决策。请按 stageReadyAt 选择新窗口，并核对 decisionDeadline。`,
        `Route accepted and backends ready. ${gate} is open. Start a fresh window after stageReadyAt and check decisionDeadline.`))
      if (scenario === 'timeout') {
        phase = t('决策超时', 'Timeout')
        gate = null
        reply('DECISION_TIMEOUT', t(
          'Agent 失联，300 秒内没有提交决策。门禁超时触发熔断，按本应用策略自动回退。',
          'The agent disconnected. No decision arrived in 300 seconds. The gate expired, opening the circuit and triggering rollback under this policy.'), { tone:'error' })
        restore()
        return
      }
      query(t(`按版本核对实际流量，读取 ${candidate} 的错误率、延迟和订单接受率。`,
        `Check actual traffic by version. Show errors, latency and order acceptance for ${candidate}.`))
      sample = { rate: 0, latency, acceptance: business ? 93.5 : 99.9, version: candidate }
      result('External report', t(
        `${candidate} 的订单接受率为 ${sample.acceptance}%，错误率为 0%，P95 延迟为 ${latency} ms。外部报告 E${weight} 已保存。`,
        `${candidate} served samples with ${sample.acceptance}% acceptance, 0% errors and ${latency} ms P95 latency. Report E${weight} is saved externally.`),
        { tone: business ? 'warning' : '' })
      if (business) {
        phase = t('复测 25%', 'Recheck at 25%')
        query(t('93.5% 低于我设定的 98% 目标。先不授权放量，在截止前再查一个独立窗口。',
          '93.5% is below my 98% goal. I’ll keep the gate open and request a fresh window before the deadline.'))
        sample = { ...sample, latency: 136 }
        result('External report', t('第二个窗口的订单接受率仍为 93.5%，报告 E25b 已保存。',
          'The second window still shows 93.5% acceptance. Report E25b is ready.'), { tone:'warning' })
        refresh()
        gate = null
        request('release_rollback', t('两次都未达标。我引用 E25 和 E25b，声明业务结果为 Failed，按当前门禁申请回退。',
          'Both windows missed my goal. I’m citing E25 and E25b, declaring Failed and requesting rollback at this gate.'), { tone:'warning' })
        restore()
        return
      }
      refresh()
      gate = null
      request('run_decide · continue', t(
        `订单接受率达到 98% 目标。我引用 E${weight}，确认本档业务通过，${weight === 100 ? '批准切换正式入口' : '批准继续放量'}。`,
        `Acceptance met my 98% goal. I’m citing E${weight} and declaring Passed to approve ${weight === 100 ? 'the primary Service switch' : 'the next stage'}.`))
    }

    phase = t('切换入口', 'Cutover')
    sample = null
    change({ live: 'green' }, 'Service', t(
      '正式 Service 改选绿槽，核对 v2 端点。路由仍全部指向预览 Service。',
      'Point the primary Service at green and check the v2 endpoints. Routing still uses preview.'))
    phase = t('排空等待', 'Drain')
    change({ previewWeight: 0 }, 'HTTPRoute', t(
      '端点检查通过。路由归一到正式 Service，固定等待 3 秒后完成资源终检。蓝槽两个 v1 Pod 保持就绪。',
      'Endpoints verified. Route via the primary Service, wait three seconds and check final resources. Both blue v1 Pods stay ready.'))
    verify(candidate, 'Promoted')
  }

  rollout()
  const point = events[injectedAt]
  if (Number.isInteger(injectedAt) && canInject(scenario, point)) {
    events.length = injectedAt + 1
    ;({ cluster, sample, phase, gate } = point)
    if (point.to !== 'metrics') query(t('请重新查询候选版本的最新错误率。', 'Recheck the latest error rate for the candidate.'))
    sample = { rate: 4.8, latency: 228, acceptance: 99.9, version: candidate }
    result('External report', t('最新窗口的错误率为 4.8%，报告 E-error 已保存。',
      'The latest window has a 4.8% error rate. Report E-error is ready.'), { tone: 'error' })
    refresh()
    gate = null
    request('release_rollback', t('超过我设定的 2% 上限。我引用 E-error，按当前门禁回退。', 'This exceeds my 2% error budget. I’m citing E-error to roll back at this gate.'), { tone: 'error' })
    restore()
  }
  const run = { blue: stable, green: candidate, events }
  return scenario === 'handoff' ? handoff(run, t) : run
}
