// A separate repair run starts after the v2 release has finished. Resource
// drift is checked against the stable record, independently of business metrics.
export function driftRepair(t) {
  const events = []
  let cluster = {
    live: 'green', preview: 'green', previewWeight: 0, green: 'v2',
    desired: 2, ready: 2, configured: true
  }
  let phase = t('订阅事件', 'Subscribe')
  function send(from, to, code, message, options) {
    events.push({ from, to, code, message, phase, cluster, ...options })
  }
  const request = (code, message) => send('agent', 'cd', code, message)
  const reply = (code, message, options) => send('cd', 'agent', code, message, options)

  request('event_subscribe', t(
    'v2 已转正。我有运维和修复权限，用 reviewer 订阅 shop/catalog 的漂移事件，从最新位置开始。',
    'I have operations and governance access. Subscribe reviewer to new drift events for shop/catalog, starting at the latest cursor.'))
  reply('event_subscribe', t(
    '订阅已创建。此应用使用审批模式。默认的 notify 模式只通知，不会修改资源。',
    'Subscription created. This app uses approval mode. The default notify mode only reports drift.'))
  request('agent_inbox', t(
    '查看 reviewer 订阅的跨应用收件箱，等待未确认的事件。',
    'Check the cross-app inbox for unacknowledged events on the reviewer subscription.'))

  phase = t('检测到漂移', 'Drift detected')
  cluster = { ...cluster, live: 'blue', desired: 1, ready: 1 }
  send('cluster', 'cd', 'Service · Deployment', t(
    '巡检发现外部变更。绿槽缩减至一个副本，正式 Service 指向了仍在运行 v1 的蓝槽。',
    'An external change reduced green to one replica and moved the live Service to blue, which still runs v1.'), { tone: 'error' })
  reply('application.drift', t(
    '收件箱中有一条 shop/catalog 的漂移事件。已返回这个应用的 cursor，处理后再确认。',
    'One drift event for shop/catalog. Here is the application’s cursor. Acknowledge it after processing.'), { tone: 'warning' })

  phase = t('诊断应用', 'Diagnose')
  request('app_inspect · diagnosis', t(
    '按应用读取诊断结果，检查是否有待处理的任务或恢复锁。',
    'Diagnose the application. Check for a pending run or a recovery lock.'))
  reply('app_inspect · diagnosis', t(
    '发现 STABLE_DRIFT。应用空闲，没有恢复锁。请用 app_repair 查看最新差异和修复条件。',
    'STABLE_DRIFT detected. The app is idle with no recovery lock. Check current differences and repair conditions with app_repair.'), { tone: 'warning' })
  phase = t('核对差异', 'Inspect')
  request('app_repair · preview', t(
    '请对照稳定版 v2，检查副本数和正式入口，并返回我有权审批的修复步骤。',
    'Compare the live replicas and Service with stable v2. Show the repair steps I can approve.'))
  reply('app_repair · preview', t(
    'allowed=true。先恢复绿槽的两个副本，再修正选择器。审批需使用本次检查返回的 previewDigest。',
    'allowed=true. Restore two green replicas before fixing the selector. Use the previewDigest from this inspection.'))
  phase = t('审批修复', 'Approve')
  request('app_repair · apply', t(
    '我已核对当前差异，用最新的 previewDigest 批准恢复 v2 的副本和入口，保持稳定版本不变。',
    'I verified the differences. Use the current previewDigest to restore the v2 replicas and Service without changing versions.'))
  reply('app_repair · apply', t(
    '已创建独立的修复任务，返回 runId。执行前再次核对审批范围和权限。',
    'A separate repair run was created. Here is its runId. I’ll recheck the approved changes and permissions before writing.'))

  phase = t('恢复副本', 'Scale up')
  cluster = { ...cluster, desired: 2 }
  send('cd', 'cluster', 'Deployment', t(
    '将 catalog-green 的副本数恢复为 2。新增 Pod 尚未就绪，暂不切换正式入口。',
    'Restore catalog-green to two replicas. Keep the live Service on blue until the new Pod is ready.'))
  cluster = { ...cluster, ready: 2 }
  send('cluster', 'cd', 'Deployment', t(
    '绿槽的两个 v2 Pod 均已就绪。镜像和配置引用符合已确认的稳定版本。',
    'Both v2 Pods in green are ready. The image and configuration reference match the confirmed stable version.'))
  phase = t('恢复入口', 'Restore')
  cluster = { ...cluster, live: 'green' }
  send('cd', 'cluster', 'Service', t(
    '将 catalog 的选择器改回绿槽。HTTPRoute 始终指向 catalog，路由权重已恢复。',
    'Point catalog back to green. The HTTPRoute still points to catalog. Its configured backend now selects v2.'))
  request('run_context', t('按 runId 查询修复任务的结果。', 'Check the repair run using its runId.'))
  reply('application.repaired', t(
    '修复任务已完成并产生 application.repaired 事件。稳定版本和代次均未改变。',
    'The repair run completed and emitted application.repaired. The stable version and generation stayed unchanged.'))
  phase = t('复核与确认', 'Verify')
  request('app_repair · preview', t('请复查稳定资源，确认差异已经消失。', 'Inspect the stable resources again for any remaining drift.'))
  reply('app_repair · preview', t(
    '巡检结果为 Healthy，未发现资源差异。业务指标需要另行核验。',
    'Inspection is Healthy with no remaining differences. Business metrics require a separate check.'))
  request('inbox_ack', t(
    '已保存本页全部处理结果。用 shop/catalog 的 cursor 确认 reviewer 的处理进度。',
    'I saved the results for the entire page. Acknowledge reviewer using the cursor for shop/catalog.'))
  reply('inbox_ack', t('reviewer 的确认位置已更新。后续事件仍可继续读取。',
    'The reviewer cursor has advanced. Later events remain available to read.'))
  request('app_inspect · live', t('最后核对稳定版本和正式入口。', 'Verify the stable version and primary Service.'))
  reply('app_inspect · live', t(
    'stableVerified=true。稳定版仍为 v2，两个副本就绪，正式 Service 已选择绿槽。',
    'stableVerified=true. Both v2 replicas are ready and the primary Service selects green.'), { outcome: 'Repaired' })
  return events
}
