import { cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs'
import { execFileSync } from 'node:child_process'
import { dirname, join, resolve } from 'node:path'
import { catalog, documentPage, pairHeadings, prepareDocument } from './docs.mjs'
import { home } from './home.mjs'

const root = resolve(process.env.AGENTCD_SOURCE || '..')
const source = file => readFileSync(join(root, file), 'utf8')
const cli = (...args) => execFileSync(join(root, 'bin/agentctl'), args, {encoding: 'utf8', maxBuffer: 16 * 1024 * 1024})
const version = source('Makefile').match(/^VERSION\s*\?=\s*([\w.-]+)\s*$/m)?.[1]
if (!version || cli('version').trim() !== version || JSON.parse(readFileSync('package.json')).version !== version) {
  throw new Error('Check Makefile and package.json versions, then run make build at the repository root.')
}

const anchors = new Map()
const locales = [
  { lang: 'en', prefix: '', t: (zh, en) => en, href: url => anchors.get('/zh' + url) ?? url },
  { lang: 'zh-CN', prefix: '/zh', t: zh => zh, href: url => '/zh' + url }
]
const catalogs = locales.map(locale => catalog(locale).map(doc =>
  prepareDocument(doc, source(`docs${locale.prefix}/${doc.id}.md`), locale)))
catalogs[1].forEach((doc, i) => pairHeadings(doc, catalogs[0][i], anchors))

function contracts() {
  const core = cli('schema')
  const all = cli('schema', '--all')
  const api = cli('openapi')
  const schema = JSON.parse(api)
  const tools = JSON.parse(all)
  const defaults = new Set(JSON.parse(core).map(tool => tool.name))
  const http = Object.values(schema.paths).flatMap(path => Object.values(path).filter(op => op.operationId))
  if (schema.info.version !== version || http.length !== tools.filter(tool => tool.method !== 'LOCAL').length ||
      defaults.size !== tools.filter(tool => tool.role === 'core').length) {
    throw new Error('The CLI and HTTP contracts disagree.')
  }
  for (const docs of catalogs) {
    const { url, operations } = docs.find(doc => doc.id === 'api')
    const entries = new Map(operations.map(entry => [entry.heading, entry]))
    if (operations.length !== tools.length || entries.size !== tools.length) {
      throw new Error(`${url} must document each of the ${tools.length} tools exactly once.`)
    }
    for (const {name, method, path, role, inputSchema} of tools) {
      const op = entries.get(name)
      if (!op || op.method !== method || op.role !== role || op.route !== (path || '') ||
          op.required.join() !== (inputSchema.required ?? []).join() || defaults.has(name) !== (role === 'core') ||
          (method !== 'LOCAL' && schema.paths[path]?.[method.toLowerCase()]?.operationId !== name)) {
        throw new Error(`${url} ${name} disagrees with agentctl schema --all or OpenAPI.`)
      }
    }
  }
  write('/files/tools.json', core)
  write('/files/tools-all.json', all)
  write('/files/openapi.json', api)
  console.log(`Verified ${defaults.size} default tools, ${tools.length} total tools and ${http.length} HTTP operations.`)
}

const work = mkdtempSync('.dist-')
const staged = join(work, 'site')

function write(url, content) {
  const path = join(staged, url, url.endsWith('/') ? 'index.html' : '')
  mkdirSync(dirname(path), { recursive: true })
  if (url.endsWith('/')) {
    // Relative links keep the same bundle usable at / and under GitHub project Pages.
    const base = '../'.repeat(url.split('/').filter(Boolean).length) || './'
    content = content.replace(/(href|src|poster)="\/(?!\/)/g, `$1="${base}`)
  }
  writeFileSync(path, content)
}

function files(path) {
  if (!/^(?:(examples|deploy)\/[\w./-]+\.(yaml|json|sh|py)|examples\/observability\/agentcd-otel\.env|skills\/agentcd-(cli|mcp)\/SKILL\.md)$/.test(path) ||
      path.includes('..')) throw new Error('Unexpected linked file ' + path)
  if (!existsSync(join(staged, 'files', path))) write('/files/' + path, source(path))
  return '/files/' + path
}

try {
  contracts()
  write('/.nojekyll', '')
  write('/LICENSE', source('LICENSE'))
  const assets = join(staged, 'assets')
  cpSync('assets', assets, { recursive: true })
  cpSync('node_modules/@fontsource-variable/inter/files/inter-latin-wght-normal.woff2', join(assets, 'inter.woff2'))
  for (const lib of ['@fontsource-variable/inter', 'lucide-static']) {
    cpSync(`node_modules/${lib}/LICENSE`, join(assets, lib.split('/').pop() + '-license.txt'))
  }
  for (const [i, locale] of locales.entries()) {
    const docs = catalogs[i]
    const report = docs.find(doc => doc.id === 'verification').url
    const search = []
    write(locale.prefix + '/', home({ version, report, locale }))
    for (const doc of docs) {
      write(doc.url, documentPage({ docs, doc, files, search, version, report, locale }))
    }
    write(locale.prefix + '/search.json', JSON.stringify(search))
  }
  execFileSync('python3', ['scripts/check.py', staged], { stdio: 'inherit' })

  // Keep the backup outside the cleanup directory in case even rollback fails.
  const previous = work + '-previous'
  if (existsSync('dist')) renameSync('dist', previous)
  try {
    renameSync(staged, 'dist')
  } catch (error) {
    if (existsSync(previous)) renameSync(previous, 'dist')
    throw error
  }
  rmSync(previous, { recursive: true, force: true })
} finally {
  rmSync(work, { recursive: true, force: true })
}
console.log(`AgentCD ${version} · Built both homepages and ${catalogs[0].length} guides per language in dist/`)
