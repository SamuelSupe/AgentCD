import { clusterView } from './cluster.mjs'
import { icon } from './layout.mjs'
import { release, scenarios } from '../assets/release.js'

// The actors share the same footprint and perspective as the home illustration.
const symbols = {
  agent: `<path d="M56 30V16"/><circle cx="56" cy="13" r="4" fill="var(--brand)"/>
    <rect x="20" y="40" width="72" height="16" rx="5" fill="var(--metal)"/>
    <rect x="26" y="25" width="60" height="44" rx="15" fill="var(--paper)"/>
    <rect x="33" y="34" width="46" height="26" rx="10" fill="var(--ink)"/>
    <path d="M46 44v6m20-6v6" stroke="var(--brand)" stroke-width="5"/>`,
  agentB: `<path d="m42 30-7-13m35 13 7-13"/><circle cx="35" cy="16" r="3.5" fill="var(--brand)"/><circle cx="77" cy="16" r="3.5" fill="var(--brand)"/>
    <rect x="20" y="40" width="72" height="16" rx="5" fill="var(--metal)"/>
    <rect x="26" y="25" width="60" height="44" rx="18" fill="var(--brand-bg)"/>
    <rect x="33" y="34" width="46" height="26" rx="11" fill="var(--ink)"/>
    <path d="M42 48q4-7 8 0m12 0q4-7 8 0" stroke="var(--brand)" stroke-width="4"/>`,
  cd: `<path d="M56 11 84 26V57L56 73 28 57V26Z" fill="#00af66" stroke="#047649"/>
    <path d="M28 26 56 11 84 26 56 41Z" fill="#42df99" stroke="none"/>
    <path d="M84 26V57L56 73V41Z" fill="#00824e" stroke="none"/>
    <path d="M29 26.5 56 41 83 26.5M56 41v31" stroke="#9df7cb" stroke-width="1.5"/>
    <image href="/assets/agentcd.svg" width="23" height="23" transform="matrix(1 .54 0 1 30.5 31.5)" style="filter:brightness(0) invert(1)"/>
    <path d="m63 46 4-2m4-2 4-2" stroke="white" stroke-width="2.5"/>`,
  metrics: `<path d="M49 54h14v12l7 4H42l7-4Z" fill="var(--metal)"/>
    <rect x="22" y="17" width="68" height="45" rx="6" fill="var(--paper)"/>
    <path d="M22 54h68M29 25h2m4 0h2"/>
    <path d="M30 44h9l6-9 7 12 8-18 7 12 5-5h10" stroke="var(--brand)" stroke-width="3.5"/>`
}

function actor(id, name, detail) {
  return `<div class="actor" data-actor="${id}">
    <svg viewBox="0 0 112 105" aria-hidden="true" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">
      <path d="m56 52 51 23-51 25L5 75Z" stroke="none" fill="var(--rule)" opacity=".55"/>
      <path d="M7 66v8q0 3 4 5l40 18q5 2 10 0l40-18q4-2 4-5v-8Z" fill="var(--metal)" stroke-width="1.6"/>
      <path d="m51 43-41 19q-7 4 0 8l41 19q5 2 10 0l41-19q7-4 0-8L61 43q-5-2-10 0Z" fill="var(--paper)" stroke-width="1.6"/>
      <path d="m19 77 8 3.6" stroke="var(--brand)" stroke-width="3"/>
      <path d="m83 84 9-4m-9 4v-3" stroke-width="1.2"/>
      <g class="actor-symbol">${symbols[id === 'agentA' ? 'agent' : id]}</g>
    </svg>
    <strong>${name}</strong><small>${detail}</small>
  </div>`
}

function connection(left, right, outbound, inbound) {
  return `<div class="connection" aria-hidden="true">
    <div data-route="${left}-${right}"><span>${outbound}</span><i></i></div>
    <div data-route="${right}-${left}"><i></i><span>${inbound}</span></div>
  </div>`
}

function agentTeam(t) {
  const line = y => `M0 ${y}H31C58 ${y} 46 50 75 50H100`
  const branch = (name, y) => `<path data-route="${name}-cd" d="${line(y)}"/>
    <path data-route="cd-${name}" d="M100 50H75C46 50 58 ${y} 31 ${y}H0"/>`
  return `<div class="team">
    ${actor('agentA','Agent A',t('待认领', 'Unclaimed'))}
    ${actor('agentB','Agent B',t('待命', 'On standby'))}
  </div>
  <div class="team-routes" aria-hidden="true">
    <svg viewBox="0 0 100 100" preserveAspectRatio="none" fill="none">
      <defs><marker id="team-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="5" markerHeight="5" orient="auto">
        <path d="M0 0L8 4 0 8Z" fill="var(--brand)"/>
      </marker></defs>
      <path d="${line(25)} ${line(75)}"/>
      ${branch('agentA', 25)}
      ${branch('agentB', 75)}
    </svg>
    <span>MCP</span>
  </div>`
}

export function demo({ t, href }) {
  const { events } = release('normal', t)
  const cases = [t('正常发布','Healthy rollout'), t('业务未达标','Missed goal'), t('决策超时','Gate timeout'), t('漂移修复','Drift repair'), t('多 Agent 协作','Agent handoff')]
  const stages = [
    ['claim', t('认领', 'Claim')], ['offer', t('邀请', 'Offer')], ['accept', t('接手', 'Accept')],
    ['resume', t('放量', 'Advance')], ['verify', t('核验', 'Verify')]
  ]
  const control = (id, label, glyph) =>
    `<button class="icon-btn" id="${id}" aria-label="${label}" title="${label}">${icon(glyph)}</button>`
  return `<section id="demo" class="shell walkthrough" aria-labelledby="walk-title">
    <div class="demo-intro">
      <div>
        <a id="reproduce" href="${href('/docs/quickstart/')}">${t('在本地复现', 'Run it locally')} ${icon('arrow-up-right')}</a>
        <a id="repair-guide" hidden href="${href('/docs/maintenance/#巡检和修复')}">${t('修复指南','Repair guide')} ${icon('arrow-up-right')}</a>
        <a id="handoff-guide" hidden href="${href('/docs/autonomy/#认领与交接')}">${t('交接指南','Handoff guide')} ${icon('arrow-up-right')}</a>
        <h2 id="walk-title">${t('Agent 驱动的灰度发布', 'Agent-led canary release')}</h2>
      </div>
      <div class="scenarios" role="group" aria-label="${t('选择演示场景', 'Release scenario')}">
        ${scenarios.map((id, i) => `<button data-scenario="${id}" aria-pressed="${i === 0}">${cases[i]}</button>`).join('')}
      </div>
    </div>
    <div class="demo">
      <div class="mission">
        ${icon('user-round')}<b>shop/catalog</b><span id="versions">v1 → v2</span>
        <span class="run-id">run-7c2a…</span>
        <div id="handoff-steps" role="group" aria-label="${t('跳转到协作阶段', 'Jump to handoff stage')}">
          ${stages.map(([id, label], i) => `<button data-milestone="${id}"><i aria-hidden="true">${i + 1}</i>${label}</button>`).join('')}
        </div>
        <span class="goal">${t('订单接受率至少 98%，每档评审后再放量。', 'Keep order acceptance at 98% or higher. Review each stage before advancing.')}</span>
        <small>${t('模拟数据', 'Simulated data')}</small>
      </div>
      <div class="actors">
        ${actor('metrics',t('观测平台','Observability'), t('提供分版本指标','Metrics by version'))}
        ${connection('metrics','agent', t('返回样本','Metric samples'), t('外部查询','Agent query'))}
        ${actor('agent','AI Agent',t('评审与决策','Reviews each stage'))}
        ${connection('agent','cd', t('MCP 请求','MCP request'), t('执行状态','Run context'))}
        ${agentTeam(t)}
        <div class="controller">
          ${actor('cd','AgentCD',t('执行与资源核验','Executes and verifies'))}
          <div class="cluster-pipe" aria-hidden="true"><i data-route="cd-cluster"></i><i data-route="cluster-cd"></i></div>
        </div>
      </div>
      ${clusterView(t)}
      <div class="playback">
        <button id="play" class="btn primary">${icon('play')}${icon('pause')}${icon('rotate-ccw')}<span>${t('播放演示','Play demo')}</span></button>
        ${control('previous', t('上一步','Previous step'),'step-back')}
        ${control('next',t('下一步','Next step'),'step-forward')}
        <input id="seek" type="range" min="0" max="${events.length - 1}" value="0" aria-label="${t('演示进度','Demo progress')}">
        <span id="position">01 / ${events.length}</span>
        <button id="speed" title="${t('切换播放速度','Change speed')}">1×</button>
        ${control('restart', t('重置演示','Reset demo'), 'rotate-ccw')}
      </div>
      <div class="demo-body">
        <div class="exchange">
          <div role="status" aria-atomic="true">
            <div class="participants"><strong id="sender">AI Agent</strong>${icon('arrow-right')}<strong id="recipient">AgentCD</strong><span id="phase">${events[0].phase}</span></div>
            <p id="message">${events[0].message}</p>
          </div>
          <div class="details">
            <a id="operation" data-evidence-href="${href('/docs/progressive-delivery/#独立观测演练')}" href="${href('/docs/api/#release_plan')}"><code>release_plan</code> ${icon('arrow-up-right')}</a>
            <button id="incident" hidden>${icon('zap')} ${t('注入错误','Inject errors')}</button>
          </div>
        </div>
        <div class="evidence">
          <div class="weights"><span id="stable">v1 · 100%</span><small>${t('配置权重','Route weights')}</small><span id="candidate">v2 · 0%</span></div>
          <div class="traffic"><i></i></div>
          <table class="metrics" id="measurements">
            <thead><tr><th id="sampling">${t('候选指标','Candidate')}</th><th>${t('观测值','Observed')}</th><th>${t('Agent 目标','Agent goal')}</th></tr></thead>
            <tbody>
              <tr><td>${t('订单接受率','Order acceptance')}</td><td id="acceptance">—</td><td>≥ 98%</td></tr>
              <tr><td>${t('错误率','Error rate')}</td><td id="rate">—</td><td>≤ 2%</td></tr>
              <tr><td>${t('P95 延迟','P95 latency')}</td><td id="latency">—</td><td>≤ 1,000 ms</td></tr>
            </tbody>
          </table>
          <table class="metrics" id="drift-state" hidden>
            <thead><tr><th>${t('稳定版巡检', 'Resource check')}</th><th>${t('当前值','Live')}</th><th>${t('v2 基线','v2 baseline')}</th></tr></thead>
            <tbody>
              <tr><td>${t('绿槽副本数','Green replicas')}</td><td id="desired-count"></td><td>2</td></tr>
              <tr><td>${t('就绪 Pod','Ready Pods')}</td><td id="ready-count"></td><td>2</td></tr>
              <tr><td>${t('正式 Service','Live Service')}</td><td id="live-track"></td><td>green</td></tr>
            </tbody>
          </table>
        </div>
      </div>
    </div>
  </section>`
}
