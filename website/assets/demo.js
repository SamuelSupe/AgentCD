import { language, prefix, t } from './locale.js'
import { mountCluster } from './cluster.js'
import { canInject, operationPath, release, scenarios } from './release.js'

const byId = id => document.getElementById(id)
const demo = byId('demo')
const demoLink = document.querySelector('#nav a[data-page="demo"]')
const actors = [...demo.querySelectorAll('[data-actor]')]
const names = Object.fromEntries(actors.map(node => [node.dataset.actor, node.querySelector('strong').textContent]))
names.cluster = t('K8s 集群', 'K8s cluster')
const routes = demo.querySelectorAll('[data-route]')
const cases = demo.querySelectorAll('[data-scenario]')
const stages = [...demo.querySelectorAll('[data-milestone]')]
const team = demo.querySelectorAll('.team .actor')
const controllerDetail = demo.querySelector('[data-actor="cd"] small')
const defaultDetail = controllerDetail.textContent
const play = byId('play')
const seek = byId('seek')
const operation = byId('operation')
const incident = byId('incident')
const speeds = [1, 1.5, 2]
let speed = 1
const scenarioParam = new URLSearchParams(location.search).get('scenario')
let scenario = scenarios.includes(scenarioParam) ? scenarioParam : 'normal'
let injectedAt = null
let run = release(scenario, t)
let current = 0
let playing = false
let timer
const renderCluster = mountCluster(jump)

function setupScenario() {
  const repair = scenario === 'drift'
  const collaborative = scenario === 'handoff'
  demo.toggleAttribute('data-handoff', collaborative)
  controllerDetail.textContent = defaultDetail
  const caption = demo.querySelector('.goal')
  byId('walk-title').textContent = collaborative ? t('多 Agent 接续发布', 'Multi-agent rollout')
    : repair ? t('Agent 驱动的漂移修复','Agent-led drift repair') : t('Agent 驱动的灰度发布', 'Agent-led canary release')
  caption.textContent = repair
    ? t('从收件箱发现漂移，预览并确认修复。', 'Diagnose drift from the inbox, then preview and approve a repair.')
    : scenario === 'timeout' ? t('Agent 失联后，决策门禁在 300 秒到期并触发回退。', 'The agent goes offline. Roll back if the gate expires after 300 seconds.')
    : t('订单接受率至少 98%，每档评审后再放量。', 'Keep order acceptance at 98% or higher. Review each stage before advancing.')
  byId('versions').textContent = repair ? t('稳定版 v2', 'Stable v2') : run.blue + ' → ' + run.green
  byId('repair-guide').hidden = !repair
  byId('handoff-guide').hidden = !collaborative
  byId('reproduce').hidden = repair || collaborative
  byId('drift-state').hidden = !repair
  byId('measurements').hidden = repair
  demo.querySelector('[data-actor="agent"] small').textContent = repair
    ? t('订阅与审批', 'Subscribes and approves') : t('评审与决策', 'Reviews each stage')
  demo.querySelector('[data-route="cd-agent"] span').textContent = repair
    ? t('事件与差异', 'Events and drift') : t('执行状态', 'Run context')
  for (const button of cases) button.setAttribute('aria-pressed', button.dataset.scenario === scenario)
  // Returning from the hero should scroll to this scenario without reloading it.
  demoLink.search = location.search
  language.search = scenario === 'normal' ? '' : '?scenario=' + scenario
}

function renderAssignment({ owner, offeredTo, epoch }, outcome) {
  controllerDetail.textContent = t('控制代次 ', 'Epoch ') + epoch
  for (const actor of team) {
    const id = actor.dataset.actor
    const holds = id === owner
    const offered = id === offeredTo
    actor.classList.toggle('owner', holds)
    actor.classList.toggle('invited', offered)
    const label = actor.querySelector('small')
    if (holds) label.textContent = outcome ? t('已完成', 'Completed') : t('持有任务', 'In control')
    else if (offered) label.textContent = t('待接受', 'Invited')
    else if (id === 'agentB') label.textContent = t('待命', 'On standby')
    else label.textContent = owner ? t('已交接', 'Handed off') : t('待认领', 'Unclaimed')
  }
  const latest = run.events.findLast((event, i) => i <= current && event.milestone)
  const active = latest ? stages.findIndex(button => button.dataset.milestone === latest.milestone) : 0
  stages.forEach((button, i) => {
    button.classList.toggle('done', i < active)
    if (i === active) button.setAttribute('aria-current', 'step')
    else button.removeAttribute('aria-current')
  })
}

function render() {
  const { blue, green, events } = run
  const { share, sample, phase, from, to, message, code, tone, outcome } = events[current]
  const last = current === events.length - 1
  if (last) playing = false

  for (const actor of actors) {
    actor.classList.toggle('speaking', actor.dataset.actor === from)
    actor.classList.toggle('receiving', actor.dataset.actor === to)
  }
  const route = from + '-' + to
  for (const path of routes) {
    const segment = path.closest('.connection') ? route.replace(/agent[AB]/, 'agent') : route
    path.classList.toggle('active', path.dataset.route === segment)
  }
  demo.dataset.tone = tone || (outcome && outcome !== 'Restored' ? 'success' : '')
  if (events[current].assignment) renderAssignment(events[current].assignment, outcome)
  renderCluster(run, current)
  byId('sender').textContent = names[from]
  byId('recipient').textContent = names[to]
  byId('phase').textContent = phase
  byId('message').textContent = message
  operation.querySelector('code').textContent = code
  const path = operationPath(code)
  if (path) operation.href = prefix + path
  else if (from === 'metrics' || to === 'metrics') operation.href = operation.dataset.evidenceHref
  else operation.removeAttribute('href')
  incident.hidden = injectedAt !== null || !canInject(scenario, events[current])

  byId('stable').textContent = blue + ' · ' + (100 - share) + '%'
  byId('candidate').textContent = green + ' · ' + share + '%'
  demo.querySelector('.traffic i').style.width = share + '%'
  if (scenario === 'drift') {
    const { desired, ready, live } = events[current].cluster
    for (const [id, value, expected] of [['desired-count', desired, 2], ['ready-count', ready, 2], ['live-track', live, 'green']]) {
      byId(id).textContent = value
      byId(id).classList.toggle('missed', value !== expected)
    }
  } else {
    const measured = sample?.version || green
    byId('sampling').textContent = !share && sample?.version === green
      ? t(`回退前的 ${green}`, `${green} before rollback`)
      : t(`${measured} 外部指标`, `${measured} external data`)
    byId('acceptance').textContent = sample ? sample.acceptance + '%' : '—'
    byId('acceptance').classList.toggle('missed', sample?.acceptance < 98)
    byId('rate').textContent = sample ? sample.rate + '%' : '—'
    byId('rate').classList.toggle('breached', sample?.rate > 2)
    byId('latency').textContent = sample ? sample.latency + ' ms' : '—'
  }

  demo.dataset.playback = playing ? 'playing' : last ? 'ended' : 'paused'
  play.querySelector('span').textContent = playing ? t('暂停','Pause') : last ? t('重播','Replay')
    : current ? t('继续','Resume') : t('播放演示','Play demo')
  byId('previous').disabled = current === 0
  byId('next').disabled = last
  byId('restart').disabled = current === 0 && !playing && injectedAt === null
  byId('position').textContent = String(current + 1).padStart(2, '0') + ' / ' + events.length
  byId('speed').textContent = speed + '×'
  seek.max = events.length - 1
  seek.value = current
  seek.setAttribute('aria-valuetext', `${current + 1} / ${events.length} · ${phase}`)
  seek.style.setProperty('--played', 100 * current / (events.length - 1) + '%')
  schedule()
}

function schedule() {
  clearTimeout(timer)
  if (playing && !document.hidden) {
    timer = setTimeout(() => {
      current++
      render()
    }, 3400 / speed)
  }
}

function reset() {
  injectedAt = null
  run = release(scenario, t)
  current = 0
  playing = false
  setupScenario()
  render()
}

for (const button of cases) {
  button.addEventListener('click', () => {
    if (scenario === button.dataset.scenario) return
    scenario = button.dataset.scenario
    const url = new URL(location.href)
    if (scenario === 'normal') url.searchParams.delete('scenario')
    else url.searchParams.set('scenario', scenario)
    url.hash = 'demo'
    history.replaceState(history.state, '', url)
    reset()
  })
}
play.addEventListener('click', () => {
  if (current === run.events.length - 1) current = 0
  playing = !playing
  render()
})
function jump(index) {
  current = Math.max(0, Math.min(index, run.events.length - 1))
  playing = false
  render()
}
for (const button of stages) {
  button.addEventListener('click', () => jump(run.events.findIndex(event => event.milestone === button.dataset.milestone)))
}
byId('previous').addEventListener('click', () => jump(current - 1))
byId('next').addEventListener('click', () => jump(current + 1))
seek.addEventListener('input', () => jump(Number(seek.value)))
byId('restart').addEventListener('click', reset)
byId('speed').addEventListener('click', () => {
  speed = speeds[(speeds.indexOf(speed) + 1) % speeds.length]
  render()
})
incident.addEventListener('click', () => {
  injectedAt = current
  run = release(scenario, t, injectedAt)
  current++
  playing = true
  play.focus({ preventScroll:true })
  render()
})
document.addEventListener('visibilitychange', schedule)

// The browser transfers the event position, never the previous language's text.
const transfer = 'agentcd-demo-switch'
language.addEventListener('click', () => {
  try {
    sessionStorage.setItem(transfer, JSON.stringify({ scenario, current, speed, injectedAt, playing }))
  } catch {}
})
try {
  const stored = sessionStorage.getItem(transfer)
  sessionStorage.removeItem(transfer)
  if (stored) {
    const state = JSON.parse(stored)
    if (state.scenario === scenario && speeds.includes(state.speed)) {
      const saved = release(state.scenario, t, state.injectedAt)
      if (Number.isInteger(state.current) && saved.events[state.current]) {
        scenario = state.scenario
        speed = state.speed
        current = state.current
        injectedAt = state.injectedAt
        playing = state.playing === true
        run = saved
      }
    }
  }
} catch {}
setupScenario()
render()

const home = document.querySelector('#nav a[data-page="home"]')
const film = byId('film')
function followDemo() {
  const bounds = demo.getBoundingClientRect()
  const filmBounds = film.getBoundingClientRect()
  const atFilm = scrollY > 0 && filmBounds.top <= innerHeight / 2 && filmBounds.bottom > innerHeight / 2
  const threshold = location.hash === '#demo' ? innerHeight - 85 : innerHeight * 0.65
  const visible = !atFilm && scrollY > 0 && bounds.top < threshold && bounds.bottom > 80
  const hash = atFilm ? '#film' : visible ? '#demo' : ''
  if (language.hash === hash) return
  language.hash = hash
  const active = visible ? demoLink : home
  const previous = visible ? home : demoLink
  previous.removeAttribute('aria-current')
  active.setAttribute('aria-current', visible ? 'location' : 'page')
}
window.addEventListener('scroll', followDemo, {passive:true})
window.addEventListener('pageshow', followDemo)
window.addEventListener('resize', followDemo)
followDemo()
