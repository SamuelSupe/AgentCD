import { includesAll, indexSections, searchPhrase, rankSections, searchable } from './search.js'
import { language, prefix, root as siteRoot, t } from './locale.js'

const root = document.documentElement
const theme = document.querySelector('.theme')
function describeTheme() {
  theme.setAttribute('aria-label', root.dataset.theme === 'dark' ? t('切换为浅色模式', 'Switch to light mode') : t('切换为深色模式', 'Switch to dark mode'))
}
describeTheme()
theme.addEventListener('click', () => {
  root.dataset.theme = root.dataset.theme === 'dark' ? 'light' : 'dark'
  try { localStorage.setItem('agentcd-theme', root.dataset.theme) } catch {}
  describeTheme()
})

// Navigation popovers share the same close behaviour on narrow screens.
const toggles = document.querySelectorAll('button[aria-controls][aria-expanded]')
function closeMenus() {
  for (const toggle of toggles) {
    toggle.setAttribute('aria-expanded', 'false')
    document.getElementById(toggle.getAttribute('aria-controls')).classList.remove('open')
  }
}
document.addEventListener('click', event => {
  const toggle = event.target.closest('button[aria-controls][aria-expanded]')
  const open = toggle?.getAttribute('aria-expanded') === 'false'
  closeMenus()
  if (open) {
    toggle.setAttribute('aria-expanded', 'true')
    const menu = document.getElementById(toggle.getAttribute('aria-controls'))
    menu.classList.add('open')
    menu.querySelector('[aria-current]')?.scrollIntoView({block:'nearest'})
  }
})

for (const button of document.querySelectorAll('.wrap')) {
  button.addEventListener('click', () => {
    button.setAttribute('aria-pressed', button.getAttribute('aria-pressed') !== 'true')
  })
}

for (const button of document.querySelectorAll('.copy')) {
  const label = button.querySelector('span')
  let reset
  button.addEventListener('click', async () => {
    const code = button.closest('.code-block').querySelector('code')
    try {
      await navigator.clipboard.writeText(code.textContent)
      button.classList.add('done')
      label.textContent = t('已复制', 'Copied')
    } catch {
      window.getSelection().selectAllChildren(code)
      label.textContent = t('已选中，请手动复制', 'Selected. Copy manually.')
    }
    clearTimeout(reset)
    reset = setTimeout(() => {
      label.textContent = t('复制', 'Copy')
      button.classList.remove('done')
    }, 2400)
  })
}

const headings = [...document.querySelectorAll('article :is(h2,h3)[id]')]
if (headings.length) {
  const side = document.querySelector('.side')
  const current = side.querySelector('[aria-current]')
  if (current.offsetTop + current.offsetHeight > side.clientHeight) {
    side.scrollTop = current.offsetTop - side.clientHeight / 2
  }
  const links = document.querySelectorAll('#toc a')
  const bar = document.querySelector('.top')
  const tools = document.querySelector('.doc-tools')
  let active = -1
  let alternate
  function followHeading() {
    const threshold = bar.offsetHeight + tools.offsetHeight + 60
    const end = window.scrollY + window.innerHeight >= root.scrollHeight - 2
    const index = end ? headings.length - 1 : headings.findLastIndex(h => h.getBoundingClientRect().top <= threshold)
    // Keep a visible deep link (including an API row), otherwise follow the reader.
    const target = document.querySelector('article :target')
    const rect = target?.getBoundingClientRect()
    const visible = rect && rect.bottom > threshold - 60 && rect.top < innerHeight
    const heading = visible ? target : window.scrollY > 0 ? headings[index] : null
    if (heading !== alternate) {
      language.hash = heading?.dataset.alternate || heading?.id || ''
      alternate = heading
    }
    if (index === active) return
    links[active]?.removeAttribute('aria-current')
    active = index
    links[active]?.setAttribute('aria-current', 'location')
  }
  window.addEventListener('scroll', followHeading, {passive:true})
  window.addEventListener('resize', followHeading)
  window.addEventListener('hashchange', followHeading)
  window.addEventListener('pageshow', followHeading)
  followHeading()
}

const reference = document.querySelector('.reference')
if (reference) {
  const rows = [...reference.querySelectorAll('tbody tr')]
  const field = reference.querySelector('input')
  const method = reference.querySelector('select')
  const empty = reference.querySelector('.no-operations')
  const count = reference.querySelector('output')
  const data = rows.map(row => searchable([...row.cells].map(cell => cell.textContent).join(' ')))
  function filter() {
    const terms = searchPhrase(field.value).split(' ')
    let hits = 0
    rows.forEach((row, i) => {
      row.hidden = (method.value && row.dataset.method !== method.value) || !includesAll(data[i], terms)
      if (!row.hidden) hits++
    })
    empty.hidden = hits !== 0
    count.textContent = hits === rows.length ? hits + t(' 项', ' operations') : hits + ' / ' + rows.length
  }
  function reset() {
    field.value = method.value = ''
    filter()
  }
  function updateResults() {
    filter()
    // A sticky filter can be hundreds of lines below the first match when the table shrinks.
    const top = reference.getBoundingClientRect().top
    if (top < field.getBoundingClientRect().top - 16 || top > window.innerHeight * .45) {
      reference.scrollIntoView({block: 'start'})
    }
  }
  function revealTarget() {
    const target = document.querySelector('.reference tr:target')
    if (!target?.hidden) return
    reset()
    target.scrollIntoView()
  }
  field.addEventListener('input', updateResults)
  method.addEventListener('change', updateResults)
  empty.querySelector('button').addEventListener('click', () => {
    reset()
    field.focus()
  })
  window.addEventListener('hashchange', revealTarget)
  window.addEventListener('pageshow', () => {
    filter()
    revealTarget()
  })
  document.querySelector('.results').addEventListener('click', event => {
    if (event.target.closest('a')?.pathname === location.pathname) reset()
  })
}

const trigger = document.querySelector('.search-trigger')
const dialog = document.querySelector('#search')
const input = dialog.querySelector('input')
const results = dialog.querySelector('.results')
const statusLine = dialog.querySelector('.search-status')
let sections, selected
if (!/Mac|iPhone|iPad/.test(navigator.platform)) trigger.querySelector('kbd').textContent = 'Ctrl K'

function selectResult(index, scroll = true) {
  const links = results.children
  if (!links.length) return
  links[selected]?.classList.remove('selected')
  selected = (index + links.length) % links.length
  links[selected].classList.add('selected')
  if (scroll) links[selected].scrollIntoView({block:'nearest'})
}

function snippet(text, terms, full = false) {
  text = text.replace(/\s+/g, ' ').trim()
  const lower = text.toLowerCase()
  const phrase = terms.join(' ')
  const highlights = lower.includes(phrase) ? [phrase] : terms
  const hits = highlights.map(term => ({ start: lower.indexOf(term), size: term.length }))
    .filter(hit => hit.start >= 0 && hit.size).sort((a, b) => a.start - b.start || b.size - a.size)
  if (!hits.length) return [text.slice(0, 90)]
  let offset = full ? 0 : Math.max(0, hits[0].start - 14)
  const end = offset + 110
  const parts = offset ? ['…'] : []
  for (const { start, size } of hits) {
    if (start < offset || start >= end) continue
    const mark = document.createElement('mark')
    mark.textContent = text.slice(start, start + size)
    parts.push(text.slice(offset, start), mark)
    offset = start + size
  }
  return [...parts, text.slice(offset, end)]
}

function renderResults() {
  if (!sections) return
  const query = input.value.trim().toLowerCase()
  const terms = query.split(/\s+/)
  let matches
  if (query) {
    matches = rankSections(sections, query)
    statusLine.textContent = matches.length
      ? t(`找到 ${matches.length} 项结果`, matches.length === 1 ? '1 result' : `${matches.length} results`)
      : t('没有匹配的结果，试试其他关键词。', 'No results. Try different keywords.')
  } else {
    const common = ['quickstart','operations','applications','maintenance','api'].map(slug => `${prefix}/docs/${slug}/`)
    matches = sections.filter(s => common.includes(s.url))
    statusLine.textContent = t('常用文档', 'Popular guides')
  }
  results.replaceChildren()
  for (const [i, item] of matches.entries()) {
    const link = document.createElement('a')
    link.href = item.url
    const heading = document.createElement('strong')
    const sub = item.page === item.heading || (item.title === item.heading && !query) ? '' : item.page + ' / '
    heading.append(...snippet(sub + item.heading, terms, true))
    const detail = document.createElement('small')
    detail.append(...snippet(item.text, terms, item.kind === 'operation'))
    link.append(heading, detail)
    link.addEventListener('click', () => dialog.close())
    link.addEventListener('pointermove', event => {
      if (event.pointerType === 'mouse' && selected !== i) selectResult(i, false)
    })
    results.append(link)
  }
  selected = 0
  results.scrollTop = 0
  results.firstElementChild?.classList.add('selected')
}

async function openSearch() {
  closeMenus()
  dialog.showModal()
  input.focus()
  input.select()
  if (!sections) {
    statusLine.textContent = t('正在加载索引…', 'Loading search index…')
    try {
      const response = await fetch(prefix + '/search.json')
      if (!response.ok) throw new Error()
      sections = indexSections((await response.json()).map(item => ({ ...item, url: siteRoot + item.url })))
    } catch {
      statusLine.textContent = t('索引加载失败，请检查网络连接后重新打开搜索。', 'Could not load the search index. Check your connection and reopen search.')
      return
    }
  }
  renderResults()
}

trigger.addEventListener('click', openSearch)
dialog.querySelector('button').addEventListener('click', () => dialog.close())
dialog.addEventListener('click', event => {
  if (event.target === dialog) dialog.close()
})
input.addEventListener('input', renderResults)
input.addEventListener('keydown', event => {
  if (event.isComposing) return
  if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
    event.preventDefault()
    selectResult(selected + (event.key === 'ArrowDown' ? 1 : -1))
  }
  if (event.key === 'Enter') results.children[selected]?.click()
})
document.addEventListener('keydown', event => {
  if (event.isComposing) return
  if (event.key === 'Escape') {
    closeMenus()
    if (dialog.open) {
      event.preventDefault()
      dialog.close()
    }
  }
  if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === 'k') {
    event.preventDefault()
    if (!dialog.open) openSearch()
  }
})
