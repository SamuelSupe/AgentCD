import { icon } from './layout.mjs'

// One cube per desired replica. Dashed outlines reserve absent slots.
const pod = `<svg class="pod" viewBox="0 0 24 26" aria-hidden="true" stroke-linejoin="round">
  <path d="m12 1 10 5.5v12L12 25 2 18.5v-12Z" fill="currentColor"/>
  <path d="m2 6.5 10 5.8 10-5.8L12 1Z" fill="white" opacity=".34"/>
  <path d="M12 12.3 22 6.5v12L12 25Z" fill="#001a12" opacity=".2"/>
  <path d="m2 6.5 10 5.8 10-5.8M12 12.3V25" stroke="var(--paper)" fill="none" opacity=".7"/>
</svg>`

function deployment(track) {
  const blue = track === 'blue'
  return `<div class="workload ${track}" id="slot-${track}" data-state="${blue ? 'ready' : 'absent'}">
    <code>catalog-${track}</code><b>${blue ? 'v1' : '—'}</b>
    <span class="pod-pair">${pod}${pod}</span><span class="replicas">${blue ? '2/2' : '—'}</span>
  </div>`
}

function resourceDialog(t) {
  return `<dialog id="resources" aria-labelledby="resource-title">
    <div class="resource-content">
      <div class="resource-heading">
        ${icon('boxes')}<h3 id="resource-title">${t('Kubernetes 资源详情', 'Kubernetes resources')}</h3>
        <button id="close-resources" class="icon-btn" aria-label="${t('关闭资源详情', 'Close resources')}" autofocus>${icon('x')}</button>
      </div>
      <div class="resource-path">Namespace <code>shop</code><span>Gateway <code>shop-http</code></span> <span>${t('模拟数据', 'Simulated data')}</span></div>
      <div class="resource-change" role="status" aria-atomic="true">
        <strong id="change-title"></strong>
        <p id="change-message"></p>
      </div>
      <dl class="resource-list">
        <div><dt>HTTPRoute<code>catalog-entry</code></dt><dd><code>catalog.test/catalog</code><span id="backends"></span></dd></div>
        <div><dt>Service<code>catalog</code></dt><dd id="live-selector"></dd></div>
        <div><dt>Service<code>catalog-preview</code></dt><dd id="preview-selector"></dd></div>
        ${['blue', 'green'].map(track => `<div>
          <dt>Deployment<code>catalog-${track}</code></dt>
          <dd id="deployment-${track}"></dd>
        </div>`).join('')}
        <div><dt>ConfigMap<code id="candidate-config"></code></dt><dd id="config-state"></dd></div>
      </dl>
      <div class="change-controls">
        <button id="before-change">${icon('arrow-left')} ${t('上一处变更', 'Previous change')}</button>
        <span id="change-count"></span>
        <button id="after-change">${t('下一处变更', 'Next change')} ${icon('arrow-right')}</button>
      </div>
    </div>
  </dialog>`
}

export function clusterView(t) {
  return `<section class="cluster" data-actor="cluster" aria-labelledby="cluster-name">
    <div class="cluster-key">
      <h3 id="cluster-name">${icon('boxes')}<strong>${t('目标 K8s 集群', 'Target K8s cluster')}</strong></h3>
      <span><span>Namespace </span><code>shop</code></span>
      <button id="inspect" aria-haspopup="dialog">${t('资源详情', 'Resources')} ${icon('maximize-2')}</button>
    </div>
    <div class="topology">
      <span class="col-head route-head"><span>HTTP</span>Route</span>
      <span class="col-head service-head">Service</span>
      <span class="col-head deployment-head">Deployment</span>
      <span class="col-head ready-head">${t('就绪 Pod', '<span>Ready </span>Pods')}</span>
      <div class="ingress">${icon('route')}<code>catalog-entry</code></div>
      <div class="split" aria-hidden="true">
        <svg viewBox="0 0 100 100" preserveAspectRatio="none">
          <path id="live-branch" d="M0 50H14Q22 50 22 41V31Q22 23 30 23H100"/>
          <path id="preview-branch" d="M0 50H14Q22 50 22 59V69Q22 77 30 77H100"/>
        </svg>
      </div>
      <span class="weight live" id="live-weight">100%</span>
      <span class="weight preview" id="preview-weight">0%</span>
      <div id="svc-live" class="service live"><code>catalog</code></div>
      <div id="svc-preview" class="service preview"><code>catalog-preview</code></div>
      <svg class="selectors" viewBox="0 0 100 100" preserveAspectRatio="none" aria-hidden="true">
        <path id="preview-link" d="M0 77H100"/>
        <path id="live-link" d="M0 23H100"/>
      </svg>
      ${deployment('blue')}
      ${deployment('green')}
    </div>
  </section>${resourceDialog(t)}`
}
