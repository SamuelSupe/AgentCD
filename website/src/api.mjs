import { icon } from './layout.mjs'

// The same Markdown rows render on GitHub and drive the searchable reference.
export function prepareReference(tokens, doc, md, { t }) {
  const lookup = t('接口速查', 'Operation lookup')
  const local = t('本地', 'Local')
  const start = tokens.findIndex(token => token.type === 'table_open')
  const end = tokens.findIndex(token => token.type === 'table_close')
  const cells = tokens.slice(start, end).filter(token => token.type === 'inline')
  if (cells.slice(0, 3).map(cell => cell.content).join('|') !== 'MCP|agentctl|HTTP' || cells.length % 5) {
    throw new Error(`${doc.url} requires a five-column operation table`)
  }
  const operations = []
  const code = cell => cell.children.filter(t => t.type === 'code_inline').map(t => t.content)
  for (let i = 5; i < cells.length; i += 5) {
    const [tool, cli, http, group, inputs] = cells.slice(i, i + 5)
    const [name] = code(tool)
    const [role] = code(group)
    const [command] = code(cli)
    const [method, route = ''] = code(http)[0].split(' ')
    if (!/^[a-z][a-z_0-9]*$/.test(name) || command !== name.replace('_', ' ').replaceAll('_', '-')) {
      throw new Error(`${doc.url} invalid CLI command for ${name}`)
    }
    operations.push({ method, route, name, role, command: 'agentctl ' + command, required: code(inputs) })
  }
  const escape = md.utils.escapeHtml
  const entries = operations.map(({method, route, name, role, command, required}) => ({
    page: doc.name, title: lookup, heading: name, url: doc.url + '#' + name,
    text: [method === 'LOCAL' ? local : method, route, '·', command, '·', role, ...required].join(' '),
    kind: 'operation', method, route, role, required
  }))
  const rows = operations.map(({method, route, name, command, role, required}) => `
    <tr id="${name}" data-method="${method}">
      <th scope="row"><a href="#${name}">${name}</a> <small>${escape(role)}</small></th>
      <td><span class="method">${method === 'LOCAL' ? local : method}</span> <code>${escape(route).replaceAll('/', '<wbr>/')}</code></td>
      <td><code>${escape(command)}</code>${required.length ? `<small>${t('必填', 'Required')} · ${escape(required.join(', '))}</small>` : ''}</td>
    </tr>`).join('')
  const methods = [...new Set(operations.map(op => op.method))].sort()
  const table = `<div class="reference">
    <div class="filter">
      <label>${icon('search')}<input type="search" aria-label="${t('筛选接口','Filter operations')}" placeholder="${t('筛选工具、角色、路径或命令','Filter by tool, role, path or CLI')}" autocomplete="off" spellcheck="false"></label>
      <select aria-label="${t('请求方法','Request method')}">
        <option value="">${t('全部方法','All methods')}</option>
        ${methods.map(method => `<option value="${method}">${method === 'LOCAL' ? local : method}</option>`).join('')}
      </select>
      <output aria-live="polite">${operations.length} ${t('项','operations')}</output>
    </div>
    <table aria-label="${t('MCP 工具、HTTP 接口和 CLI 命令对照','MCP tools, HTTP endpoints, and CLI commands')}">
      <thead><tr><th>${t('MCP 工具','MCP tool')}</th><th>${t('HTTP 接口','HTTP endpoint')}</th><th>${t('CLI 命令','CLI command')}</th></tr></thead>
      <tbody>${rows}</tbody>
    </table>
    <div class="no-operations" hidden>${t('没有匹配的操作。','No matching operations. ')}<button>${t('清除筛选','Clear filters')}</button>
    </div>
  </div>`

  tokens.splice(start, end - start + 1, { type: 'html_block', content: table })
  return entries
}

export function apiShortcuts({ t, href }) {
  const link = fragment => href('/docs/api/#' + fragment)
  return `<nav class="api-shortcuts" aria-label="${t('接入方式','Integration options')}">
    <a href="${link('接口速查')}">${icon('list-filter')}${t('接口速查','Operation lookup')}</a>
    <a href="${link('连接身份和请求记录')}">${t('CLI 配置','CLI setup')}</a>
    <a href="${link('mcp-接入')}">${t('MCP 接入','MCP integration')}</a>
    <a href="${link('http-调用')}">${t('HTTP 调用','HTTP calls')}</a>
    <a href="/files/tools.json">${t('默认工具','Core schema')}</a>
    <a href="/files/tools-all.json">${t('全部工具','All tools')}</a>
    <a href="/files/openapi.json">OpenAPI ${icon('arrow-up-right')}</a>
  </nav>`
}
