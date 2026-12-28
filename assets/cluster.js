import { t } from './locale.js'

const byId = id => document.getElementById(id)
const absent = t('未创建', 'Not present')

function service(name, track, weight) {
  const preview = name === 'preview'
  const start = preview ? 77 : 23
  const end = track === 'green' ? 77 : 23
  const link = byId(name + '-link')
  link.setAttribute('d', `M0 ${start} C52 ${start} 48 ${end} 100 ${end}`)
  link.classList.toggle('missing', !track)
  byId('svc-' + name).classList.toggle('absent', !track)
  const label = byId(name + '-weight')
  label.textContent = weight + '%'
  for (const el of [label, link, byId('svc-' + name), byId(name + '-branch')]) {
    el.classList.toggle('carrying', weight > 0)
    el.classList.toggle('to-green', track === 'green')
  }
  byId(name + '-selector').textContent = track ? `→ catalog-${track}` : absent
}

function workload(track, version, ready, traffic, desired = 2) {
  const slot = byId('slot-' + track)
  slot.dataset.state = !version ? 'absent' : ready === desired ? 'ready' : 'starting'
  slot.classList.toggle('carrying', traffic > 0)
  slot.querySelector('b').textContent = version || '—'
  slot.querySelector('.pod:last-child').classList.toggle('removed', desired === 1)
  slot.classList.toggle('partial', ready === 1)
  slot.querySelector('.replicas').textContent = version ? ready + '/' + desired : '—'
  const deployment = byId('deployment-' + track)
  if (version) {
    const image = document.createElement('code')
    image.textContent = 'agentcd-orders:' + version
    deployment.replaceChildren(image, `catalog-${version} · ${ready}/${desired} ${t('就绪', 'ready')}`)
  } else {
    deployment.textContent = absent
  }
}

// Snapshots are shared by all messages between two changes. Navigating the
// resource view always moves the same playhead as the main diagram.
export function mountCluster(jump) {
  const dialog = byId('resources')
  const before = byId('before-change')
  const after = byId('after-change')
  let current, changes, active, previousCluster
  byId('inspect').addEventListener('click', () => {
    jump(current)
    dialog.showModal()
  })
  byId('close-resources').addEventListener('click', () => dialog.close())
  dialog.addEventListener('click', event => {
    if (event.target === dialog) dialog.close()
  })
  before.addEventListener('click', () => jump(changes[active - 1]))
  after.addEventListener('click', () => jump(changes[active + 1]))

  return ({ blue, green: target, events }, index) => {
    current = index
    const { cluster, share } = events[index]
    if (cluster === previousCluster) return
    previousCluster = cluster
    const { live, preview, green, ready, previewWeight, configured } = cluster
    service('live', live, 100 - previewWeight)
    service('preview', preview, previewWeight)
    workload('blue', blue, 2, 100 - share)
    workload('green', green, ready, share, cluster.desired)

    changes = events.flatMap((event, i) => event.cluster !== events[i - 1]?.cluster ? [i] : [])
    active = changes.findLastIndex(i => i <= index)
    const change = events[changes[active]]
    const baseline = events[0].cluster
    const patrol = baseline.live === 'green'
    byId('change-title').textContent = active ? change.phase :
      baseline.previewWeight ? t('交接前 · 灰度 25%', 'Before handoff · 25% canary') :
      patrol ? t('巡检基线', 'Stable baseline') : t('发布前', 'Before rollout')
    byId('change-message').textContent = active ? change.message : baseline.previewWeight
      ? t('正式 Service 指向蓝槽 v1，预览 Service 指向绿槽 v2。各有两个就绪 Pod，流量分别为 75% 和 25%。',
        'The live Service selects blue v1 (75%) and the preview Service selects green v2 (25%). Each has two ready Pods.')
      : patrol
      ? t('已转正的 v2 在绿槽运行，两个副本就绪。正式 Service 将全部流量送往绿槽。', 'Both replicas of stable v2 are ready in green. The live Service sends all traffic to green.')
      : green
      ? t('正式和预览 Service 均指向蓝槽 v4。绿槽保留 v2，未接收流量。', 'Both Services select blue v4. Green still runs v2 without traffic.')
      : t('正式 Service 指向蓝槽 v1。预览 Service 和绿槽尚未创建。', 'The live Service selects blue v1. The preview Service and green Deployment do not exist yet.')
    byId('change-count').textContent = `${active + 1} / ${changes.length}`
    before.disabled = active === 0
    after.disabled = active === changes.length - 1
    byId('backends').textContent = [
      previewWeight < 100 && `catalog ${100 - previewWeight}%`,
      previewWeight > 0 && `catalog-preview ${previewWeight}%`
    ].filter(Boolean).join(' · ')
    byId('candidate-config').textContent = 'catalog-' + target
    byId('config-state').textContent = !configured ? absent : green === target
      ? t('由 catalog-green 引用', 'Used by catalog-green')
      : t('回退后保留', 'Retained after rollback')
  }
}
