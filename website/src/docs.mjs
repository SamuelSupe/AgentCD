import MarkdownIt from 'markdown-it'
import hljs from 'highlight.js/lib/core'
import bash from 'highlight.js/lib/languages/bash'
import json from 'highlight.js/lib/languages/json'
import yaml from 'highlight.js/lib/languages/yaml'
import { icon, page } from './layout.mjs'
import { apiShortcuts, prepareReference } from './api.mjs'

hljs.registerLanguage('bash', bash)
hljs.registerLanguage('json', json)
hljs.registerLanguage('yaml', yaml)
hljs.registerAliases('dotenv', { languageName: 'bash' })

const md = new MarkdownIt()
const escape = md.utils.escapeHtml

md.renderer.rules.fence = (tokens, i, options, { t }) => {
  const { content, info } = tokens[i]
  const language = info.trim() || 'text'
  const highlighted = hljs.getLanguage(language)
    ? hljs.highlight(content, { language }).value
    : escape(content)
  const wrap = language !== 'text' && content.split('\n').some(line => line.length > 34)
    ? `<button class="wrap" aria-pressed="false">${icon('wrap-text')}${t('换行','Wrap')}</button>` : ''
  return `<div class="code-block">
    <div class="code-label">${escape(language)}
      ${wrap}
      <button class="copy" aria-label="${t('复制代码','Copy code')}">${icon('copy')}${icon('check')}<span aria-live="polite">${t('复制','Copy')}</span></button>
    </div>
    <pre tabindex="0"><code>${highlighted}</code></pre>
  </div>`
}
md.renderer.rules.table_open = () => '<div class="table-scroll" tabindex="0"><table>'
md.renderer.rules.table_close = () => '</table></div>'

function rewriteLinks(children, doc, files, locale) {
  for (const child of children) {
    if (child.type !== 'link_open') continue
    const href = child.attrGet('href')
    if (/^https?:/.test(href)) continue
    const [file, hash] = href.split('#')
    const source = file.replace(/^(\.\.\/)+/, '')
    let url
    if (!file) url = doc.url
    else if (/^README(\.zh-CN)?\.md$/.test(source)) url = locale.prefix + '/'
    else if (source === 'examples/applications/') url = locale.prefix + '/docs/applications/'
    else if (file.endsWith('.md') && !file.startsWith('../')) url = locale.prefix + docUrl(file.slice(0, -3))
    else url = files(source)
    child.attrSet('href', url + (hash ? '#' + decodeURIComponent(hash) : ''))
  }
}

const docUrl = id => id === 'index' ? '/docs/' : `/docs/${id}/`

export function catalog({ t, prefix }) {
  const groups = [
    [t('入门', 'Getting started'), [
      ['index', t('文档概览', 'Overview')],
      ['quickstart', t('快速开始', 'Quickstart')],
      ['operations', t('安装与运维', 'Installation and operations')]
    ]],
    [t('发布指南', 'Release guides'), [
      ['onboarding', t('制品与已有应用', 'Artifacts and adoption')],
      ['applications', t('应用与版本发布', 'Applications and releases')],
      ['stateful', t('有状态交付与清单包', 'Stateful delivery & bundles')],
      ['progressive-delivery', t('渐进式发布', 'Progressive delivery')],
      ['workflows', t('独立操作与控制权', 'Operations and control')],
      ['autonomy', t('Agent 协作与审批', 'Agent coordination and approvals')]
    ]],
    [t('参考', 'Reference'), [
      ['api', t('API 参考', 'API reference')],
      ['architecture', t('架构与执行边界', 'Architecture')]
    ]],
    [t('运维', 'Operations'), [
      ['maintenance', t('应用事件与巡检', 'Events and drift checks')],
      ['observability', t('平台可观测性', 'Observability')],
      ['resilience', t('高可用与恢复', 'High availability and recovery')]
    ]],
    [t('版本', 'Release'), [
      ['verification', t('验收结果', 'Verification')]
    ]]
  ]
  return groups.flatMap(([group, entries]) => entries.map(([id, name]) => ({ group, id, name, url: prefix + docUrl(id) })))
}

function sidebar(docs, current) {
  return docs.map(({group, name, url}, i) =>
    (group === docs[i-1]?.group ? '' : `<h2>${group}</h2>`) +
    `<a href="${url}" ${url === current.url ? 'aria-current="page"' : ''}>${name}</a>`
  ).join('')
}

function pager(doc, prev, t) {
  if (!doc) return '<span></span>'
  return `<a href="${doc.url}">
    <small>${prev ? icon('arrow-left') + t(' 上一篇', ' Previous') : t('下一篇 ', 'Next ') + icon('arrow-right')}</small>
    <strong>${doc.name}</strong></a>`
}

// Resolve the two sets of anchors before touching links, including links to later pages.
export function prepareDocument(doc, text, locale) {
  const tokens = md.parse(text, {})
  const operations = doc.id === 'api' ? prepareReference(tokens, doc, md, locale) : []
  const headings = []
  const seen = new Set()
  tokens.forEach((token, i) => {
    if (token.type !== 'heading_open' || token.tag === 'h1') return
    const name = tokens[i+1].children.map(child => child.content).join('')
    const base = name.toLowerCase().replace(/[^\p{L}\p{N}\s_-]/gu, '').trim().replace(/\s+/g, '-')
    let id = base
    for (let n = 1; seen.has(id); n++) id = base + '-' + n
    seen.add(id)
    token.attrSet('id', id)
    tokens[i+2].meta = { id }
    headings.push({ id, token, name })
  })
  return { ...doc, tokens, operations, headings }
}

export function pairHeadings(zh, en, anchors) {
  if (zh.headings.length !== en.headings.length) {
    throw new Error(`${zh.id} 中英文标题数量不一致`)
  }
  zh.headings.forEach(({ id, token }, i) => {
    const other = en.headings[i]
    if (token.tag !== other.token.tag) throw new Error(`${zh.id} 的 ${id} 中英文标题层级不一致`)
    token.attrSet('data-alternate', other.id)
    other.token.attrSet('data-alternate', id)
    anchors.set(zh.url + '#' + id, en.url + '#' + other.id)
  })
}

md.renderer.rules.heading_close = (tokens, i, options, { t }) => {
  const { meta, tag } = tokens[i]
  const anchor = meta ? `<a class="anchor" aria-label="${t('本节链接','Section link')}" href="#${meta.id}">#</a>` : ''
  return `${anchor}</${tag}>\n`
}

export function documentPage({ docs, doc, files, search, version, report, locale }) {
  const { t, prefix } = locale
  const { tokens, operations, headings } = doc
  if (doc.id === 'api') {
    const intro = tokens.findIndex(token => token.type === 'heading_close')
    tokens.splice(intro + 1, 0, { type: 'html_block', content: apiShortcuts(locale) })
  }
  const toc = headings.map(({ id, token, name }) =>
    `<a class="${token.tag}" href="#${id}">${escape(name)}</a>`
  ).join('')
  const sections = []
  let title, section
  tokens.forEach((token, i) => {
    if (token.type === 'heading_open') {
      const heading = tokens[i+1].content
      if (token.tag === 'h1') title = heading
      const id = token.attrGet('id')
      const url = doc.url + (id ? '#' + id : '')
      section = { title, page: doc.name, heading, url, text: '' }
      sections.push(section)
    } else if (token.type === 'inline') {
      rewriteLinks(token.children, doc, files, locale)
      if (tokens[i-1].type !== 'heading_open') {
        section.text += token.children.map(child => child.content).join('') + ' '
      }
    } else if (token.type === 'fence') {
      section.text += token.content + ' '
    }
  })
  if (!sections[0].text.trim()) sections[0].text = sections[1]?.text.slice(0, 120) ?? ''
  search.push(...sections, ...operations)
  const isReport = doc.id === 'verification'
  const html = md.renderer.render(tokens, md.options, locale)
  const index = docs.indexOf(doc)
  const navigation = t('文档导航', 'Browse docs')
  const contents = t('本页目录', 'On this page')
  const content = `<div class="doc-tools">
      <button aria-controls="sidebar" aria-expanded="false">${icon('panel-left')} ${navigation}</button>
      <button aria-controls="toc" aria-expanded="false">${contents} ${icon('chevron-down')}</button>
    </div>
    <div class="shell doc-layout">
      <nav class="side" id="sidebar" aria-label="${navigation}">${sidebar(docs, doc)}</nav>
      <main id="main">
        <div class="crumb"><a href="${prefix}/docs/">${t('文档','Docs')}</a> ${icon('chevron-right')} ${doc.group}</div>
        <article>${html}</article>
        <nav class="pager" aria-label="${t('相邻文档','Adjacent pages')}">${pager(docs[index-1], true, t)}${pager(docs[index+1], false, t)}</nav>
      </main>
      <nav id="toc" aria-label="${contents}"><h2>${contents}</h2>${toc}</nav>
    </div>`
  return page({
    active: doc.id === 'api' ? 'api' : isReport ? 'reports' : 'docs',
    title: escape(title) + (doc.id === 'index' ? '' : t(' · AgentCD 文档', ' · AgentCD Docs')),
    description: escape(sections[0].text.trim().slice(0, 144)), version, report, content, locale, url: doc.url
  })
}
