import { readFileSync } from 'node:fs'

export function icon(name) {
  return readFileSync(`node_modules/lucide-static/icons/${name}.svg`, 'utf8')
    .replace(/^[\s\S]*?<svg/, '<svg aria-hidden="true"')
}

export function page({ active, title, description, content, version, report, locale, url }) {
  const { t, prefix, lang } = locale
  const base = url.slice(prefix.length)
  const alternate = t(base, '/zh' + base)
  const otherLang = t('en', 'zh-CN')
  const brand = `<a class="brand" href="${prefix}/"><img src="/assets/agentcd.svg" alt="" width="36" height="36">AgentCD</a>`
  const nav = [
    ['home', prefix + '/', t('首页', 'Home')],
    ['demo', prefix + '/#demo', t('发布演示', 'Demo')],
    ['docs', prefix + '/docs/', t('文档', 'Docs')],
    ['api', prefix + '/docs/api/', t('API 参考', 'API reference')],
    ['reports', report, t('验收', 'Verification')],
    ['github', 'https://github.com/SamuelSupe/AgentCD', 'GitHub']
  ]
  const search = t('搜索文档', 'Search docs')
  return `<!doctype html>
<html lang="${lang}">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>${title}</title>
  <meta name="description" content="${description}">
  <link rel="alternate" hreflang="zh-CN" href="/zh${base}">
  <link rel="alternate" hreflang="en" href="${base}">
  <link rel="icon" href="/assets/agentcd.svg" type="image/svg+xml">
  <link rel="preload" as="font" href="/assets/inter.woff2" type="font/woff2" crossorigin>
  <script>try{if(localStorage.getItem('agentcd-theme')==='dark')document.documentElement.dataset.theme='dark'}catch{}</script>
  <link rel="stylesheet" href="/assets/base.css">
  <link rel="stylesheet" href="/assets/${active === 'home' ? 'home' : 'docs'}.css">
  ${active === 'home' ? '<link rel="stylesheet" href="/assets/demo.css"><link rel="stylesheet" href="/assets/cluster.css"><link rel="stylesheet" href="/assets/handoff.css">' : ''}
  <script src="/assets/site.js" type="module"></script>
</head>
<body id="top">
  <a class="skip" href="#main">${t('跳到正文', 'Skip to content')}</a>
  <header class="top">
    <div class="shell top-inner">
      ${brand}
      <nav id="nav" aria-label="${t('主导航', 'Main navigation')}">
        ${nav.map(([key, href, name]) => `<a data-page="${key}" href="${href}" ${active === key ? 'aria-current="page"' : ''}>${name}</a>`).join('')}
      </nav>
      <div class="top-actions">
        <button class="search-trigger" aria-label="${search}" aria-haspopup="dialog">
          ${icon('search')}<span>${search}</span><kbd>⌘ K</kbd>
        </button>
        <a class="language" href="${alternate}" hreflang="${otherLang}" lang="${otherLang}" title="${t('English', '简体中文')}">${icon('globe')}${t('EN', '中文')}</a>
        <button class="theme icon-btn" aria-label="${t('切换为深色模式','Switch to dark mode')}">${icon('sun')}${icon('moon')}</button>
        <button class="burger icon-btn" aria-label="${t('主菜单','Main menu')}" aria-controls="nav" aria-expanded="false">${icon('menu')}${icon('x')}</button>
      </div>
    </div>
  </header>
  ${content}
  <footer>
    <div class="shell foot-inner">
      ${brand}<a class="version" href="${report}">${t('验收', 'Verification')} · v${version}</a>
      <div class="foot-links">
        <a href="${prefix}/docs/quickstart/">${t('快速开始','Quickstart')}</a>
        <a href="${prefix}/docs/architecture/">${t('架构','Architecture')}</a>
        <a href="${prefix}/docs/api/">${t('API 参考','API reference')}</a>
        <a href="https://github.com/SamuelSupe/AgentCD/releases/tag/v${version}">${t('下载','Downloads')}</a>
        <a href="#top" class="to-top">${t('返回顶部','Back to top')} ${icon('arrow-up')}</a>
      </div>
    </div>
  </footer>
  <dialog id="search" aria-label="${search}">
    <div class="search-line">${icon('search')}
      <input type="search" placeholder="${t('搜索文档、命令或错误码…','Search docs, commands, or error codes…')}" aria-label="${t('搜索关键词','Search query')}" aria-controls="matches" autofocus autocomplete="off" spellcheck="false">
      <button aria-label="${t('关闭搜索','Close search')}" class="icon-btn">${icon('x')}</button>
    </div>
    <p class="search-status" aria-live="polite"></p>
    <div class="results" id="matches"></div>
    <div class="search-keys"><span><kbd>↑</kbd> <kbd>↓</kbd> ${t('选择','Select')}</span><span><kbd>Enter</kbd> ${t('打开','Open')}</span><span><kbd>Esc</kbd> ${t('关闭','Close')}</span></div>
  </dialog>
</body>
</html>`
}
