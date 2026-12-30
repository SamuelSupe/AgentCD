import { icon, page } from './layout.mjs'
import { diagram } from './illustration.mjs'
import { demo } from './demo.mjs'

const symbols = [
  '<path d="M6 23H4l4-7v-3a10 10 0 0 1 20 0v3l4 7H6Zm7 5a5 5 0 0 0 10 0"/><circle class="accent" cx="28" cy="8" r="5" fill="var(--paper)"/>',
  '<path d="M8 10v16m0-8h10a9 9 0 0 0 9-9m-12 9a12 12 0 0 1 10 6"/><circle cx="8" cy="7" r="3.5"/><circle cx="8" cy="29" r="3.5"/><circle cx="27" cy="7" r="3.5"/><circle class="accent" cx="27" cy="28.5" r="4"/>',
  '<rect x="3" y="5" width="30" height="7" rx="2"/><path d="M6 12v16q0 3 3 3h18q3 0 3-3V12"/><path class="accent" d="M14 19h8"/>',
  '<path d="M18 2.8C14 6 9 7 5.5 7.5V17C5.5 25 11 30 18 33c7-3 12.5-8 12.5-16V7.5C26 7 22 6 18 2.8Z"/><path class="accent" d="m12.8 17.8 3.5 3.5 7.3-7.5"/>'
]

export function home({ version, report, locale }) {
  const { t, href, prefix } = locale
  const film = '/assets/film/agentcd-' + t('zh', 'en')
  const features = [
    ['/docs/maintenance/#订阅与确认', t('应用事件订阅', 'Application events'),
      t('订阅待评审、熔断和漂移事件，断线后从确认的位置接续。', 'Follow reviews, circuit breakers, and drift. Resume from the last acknowledged event.')],
    ['/docs/progressive-delivery/', t('渐进式发布', 'Staged rollouts'),
      t('蓝绿一次切换，灰度逐档放量。Agent 核对每档指标后再做决定。', 'Switch traffic in one step or have the agent review each canary stage.')],
    ['/docs/maintenance/#保留策略', t('制品与历史归档', 'Artifact retention'),
      t('按策略归档旧版本和任务，保留稳定版与回退所需的制品。', 'Archive older versions and runs while protecting the artifacts needed for rollback.')],
    ['/docs/stateful/', t('有状态与清单包交付', 'Stateful & bundle delivery'),
      t('AI 零写权起草与评估，人类把关 StatefulSet、Operator CR、DaemonSet 与 OCI 清单包。', 'Zero-write AI copilots draft and assess while humans gate StatefulSets, Operator CRs, DaemonSets and OCI bundles.')]
  ]
  const title = t('面向 AI Agent 的持续交付系统', 'Continuous delivery for AI agents')
  const description = t('AgentCD 让 AI Agent 通过 CLI、MCP 或 HTTP 在 Kubernetes 上安全交付无状态应用、人类把关的有状态服务和不可变 OCI 清单包，支持渐进式发布、回退、事件订阅和漂移修复。', 'AgentCD lets AI agents deliver stateless apps, human-gated stateful workloads, and immutable OCI manifest bundles on Kubernetes through the CLI, MCP, or HTTP, with staged rollouts, rollback, events, and drift repair.')
  const content = `<main id="main">
    <section class="hero shell">
      <div class="hero-copy">
        <a class="news" href="https://github.com/SamuelSupe/AgentCD/releases/tag/v${version}"><span>v${version}</span>${t('下载与发行说明','Downloads and release notes')} ${icon('arrow-right')}</a>
        <h1>${t('面向 AI Agent 的<br>持续交付系统','Continuous delivery<br>for AI agents')}<span class="period"></span></h1>
        <p>${t('Agent 从外部观测平台获取证据，决定放量或回退。<br class="wide">AgentCD 在 Kubernetes 上执行发布、核验资源并记录结果。','Your agent checks the evidence in your observability platform. AgentCD rolls out each stage on Kubernetes, verifies resources, and records the outcome.')}</p>
        <div class="cta"><a class="btn primary" href="${prefix}/docs/quickstart/">${t('快速开始','Get started')} ${icon('arrow-right')}</a>
        <a class="btn secondary" href="#demo">${icon('circle-play')} ${t('发布演示','View demo')}</a>
        <a class="film-link" href="#film">${icon('clapperboard')} ${t('观看短片','Watch film')} · 1:00</a></div>
      </div>
      <div class="hero-art">${diagram()}</div>
    </section>
    <section class="features" aria-label="${t('核心能力','Key features')}">
      <div class="shell feature-list">
        ${features.map(([url, name, summary], i) => `<a href="${href(url)}">
          <svg class="symbol" viewBox="0 0 36 36" fill="none" stroke="currentColor" stroke-linecap="round" stroke-linejoin="round" stroke-width="2.2" aria-hidden="true">${symbols[i]}</svg>
          <h2>${name} ${icon('arrow-up-right')}</h2>
          <p>${summary}</p></a>`).join('')}
      </div>
    </section>
    <section id="film" class="shell film" aria-labelledby="film-title">
      <div>
        <span class="film-label">${icon('clapperboard')} ${t('产品短片', 'Product film')} · 1:00</span>
        <h2 id="film-title">${t('凌晨两点的发布', 'The 2 AM rollout')}</h2>
        <p id="film-summary">${t('这次模拟发布中，请求错误率为零，订单接受率却跌至 93.5%。智能体如何发现问题、通过 AgentCD 回退版本并确认业务恢复？', 'In this simulation, the error rate is zero, yet order acceptance falls to 93.5%. Watch the agent roll back with AgentCD and verify recovery.')}</p>
        <a href="?scenario=business#demo">${t('逐步查看这次回退', 'Step through the rollback')} ${icon('arrow-right')}</a>
      </div>
      <video controls playsinline preload="none" width="1280" height="720" poster="${film}.webp" src="${film}.mp4"
        aria-labelledby="film-title" aria-describedby="film-summary">
        <a href="${film}.mp4">${t('下载 AgentCD 宣传片', 'Download the AgentCD film')} (MP4)</a>
      </video>
    </section>
    ${demo(locale)}
  </main><script src="/assets/demo.js" type="module"></script>`
  return page({active: 'home', title: 'AgentCD · ' + title, description, content, version, report, locale, url: prefix + '/'})
}
