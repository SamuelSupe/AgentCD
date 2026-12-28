// The receiving identity must collect its own evidence before deciding.
export function handoff(rollout, t) {
  const start = rollout.events.findIndex(event => event.gate === 'review25' && event.to === 'metrics')
  if (start < 0) throw new Error('Handoff requires a pending decision at 25%')
  const { cluster, share } = rollout.events[start]
  const events = []
  let assignment = { epoch: 2, owner: null, offeredTo: null }
  let phase = t('待认领', 'Awaiting claim')
  function send(from, to, code, message, milestone) {
    events.push({ from, to, code, message, phase, cluster, share, gate: 'review25', assignment, milestone })
  }

  send('agentA', 'cd', 'run_context', t(
    '我发起的发布已到 25% 灰度。交班前，我要核对并认领待评审的任务，再交给 Agent B 继续发布。',
    'My rollout is at 25%. Before my shift ends, I’ll check the pending review, claim the run and hand it off to Agent B.'))
  send('cd', 'agentA', 'run_context', t(
    '任务在 review25 等待决策，还没有人认领。计划修订号为 1，控制代次为 2，本档评审截止时间是 14:05。',
    'The review25 gate is open and unclaimed. Plan revision 1, control epoch 2. The review deadline is 14:05.'))

  phase = t('认领任务', 'Claim')
  send('agentA', 'cd', 'run_coordinate · claim', t(
    '我用修订号 1 和控制代次 2 认领任务，租期 300 秒，负责核对这档灰度的业务指标。',
    'I’m claiming the run for 300 seconds to review the canary metrics, using revision 1 and epoch 2.'))
  assignment = { epoch: 3, owner: 'agentA', offeredTo: null }
  send('cd', 'agentA', 'run_coordinate · claim', t(
    '已核验权限，Agent A 认领成功。控制代次升至 3。灰度仍为 25%，评审截止时间不变。',
    'Permissions checked. Agent A now owns the claim at epoch 3. Traffic stays at 25% and the review deadline is unchanged.'), 'claim')
  send('agentA', 'cd', 'run_context', t(
    '请提供当前门禁、就绪时间和剩余步骤，我需要核对 Agent B 的权限范围。',
    'Show me the open gate, readiness time and remaining steps so I can check the scope for Agent B.'))
  send('cd', 'agentA', 'run_context', t(
    'review25 尚未决策。可以邀请有权执行剩余计划的 Agent，接收方需自行核对外部证据。',
    'The review25 decision is pending. Invite an agent authorized for the remaining plan. The recipient must check the external evidence.'))

  phase = t('发出邀请', 'Invite')
  send('agentA', 'cd', 'run_coordinate · offer', t(
    '我要交班。请用控制代次 3 邀请 Agent B 接续这个任务，接收身份为 system:serviceaccount:shop:agent-b。',
    'My shift is ending. Using epoch 3, invite Agent B (system:serviceaccount:shop:agent-b) to take over this run.'))
  assignment = { ...assignment, epoch: 4, offeredTo: 'agentB' }
  send('cd', 'agentA', 'run_coordinate · offer', t(
    '已核验接收资格并发出邀请。Agent A 仍持有任务，等待 Agent B 接受。流量保持在 25%。',
    'Agent B is eligible and the offer is open. Agent A retains the claim until B accepts. Traffic stays at 25%.'), 'offer')
  send('agentB', 'cd', 'run_context', t(
    '我收到了交接邀请。请读取同一任务，核对接收人、当前评审点和剩余时间。',
    'I received a handoff offer. Show me the recipient, review gate and deadline on the same run.'))
  send('cd', 'agentB', 'run_context', t(
    '邀请对象是 Agent B。当前控制代次为 4，修订号仍为 1。review25 仍待决定，截止时间是 14:05。',
    'The offer is for Agent B. The epoch is 4 and the revision is still 1. The review25 decision is due at 14:05.'))

  phase = t('接受交接', 'Accept')
  send('agentB', 'cd', 'run_coordinate · accept', t(
    '已核对交接范围。我用修订号 1 和控制代次 4 接受邀请，接续这次灰度发布。',
    'I verified the scope. I accept the offer at revision 1 and epoch 4 to continue this canary.'))
  assignment = { epoch: 5, owner: 'agentB', offeredTo: null }
  send('cd', 'agentB', 'run_coordinate · accept', t(
    '权限和租约复核通过，任务已交给 Agent B。控制代次升至 5，旧代次的写入失效。流量仍为 25%。',
    'Permissions and lease verified. Agent B now holds the run at epoch 5. Writes with earlier epochs are stale. Traffic remains at 25%.'), 'accept')
  send('agentB', 'cd', 'run_context', t(
    '我已接手。请刷新就绪时间和截止时间，我将在外部核实订单接受率。',
    'I’ve accepted. Refresh the readiness time and deadline so I can verify order acceptance externally.'))
  send('cd', 'agentB', 'run_context', t(
    'review25 等待决策。截止时间仍为 14:05，请使用代次 5 和当前动作参数。',
    'The review25 gate is still open until 14:05. Use epoch 5 and the current action arguments.'))

  for (const event of rollout.events.slice(start)) {
    const next = { ...event, assignment }
    if (next.from === 'agent') next.from = 'agentB'
    if (next.to === 'agent') next.to = 'agentB'
    if (event.code === 'run_decide · continue' && event.share === 25) {
      next.phase = t('接续发布', 'Continue')
      next.message = t(
        'E25 显示订单接受率达到 98% 目标。我用代次 5 引用该报告，批准放量到 50%。',
        'E25 clears the 98% target. I’m citing this report at epoch 5 to approve the move to 50%.')
    }
    if (event.code === 'HTTPRoute' && event.share === 50) {
      next.milestone = 'resume'
      next.message = t(
        'Agent B 核验 E25 并批准继续。更新 catalog-entry，将 catalog-preview 的流量从 25% 提高到 50%，其余流量仍走 catalog。',
        'Agent B verified E25 and approved the next stage. Update catalog-entry to raise catalog-preview from 25% to 50%. The rest stays on catalog.')
    }
    if (event === rollout.events.at(-1)) {
      next.milestone = 'verify'
      next.message = t(
        '复核窗口内全部样本均为 v2，订单接受率为 99.9%。Agent B 完成了 Agent A 发起的发布。',
        'All samples reached v2 with 99.9% acceptance. Agent B completed the rollout started by Agent A.')
    }
    events.push(next)
  }
  return { ...rollout, events }
}
