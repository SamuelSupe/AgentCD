import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { indexSections, rankSections } from '../assets/search.js'

const load = path => JSON.parse(readFileSync('dist/' + path, 'utf8'))
const tools = load('files/tools-all.json')

for (const prefix of ['', '/zh']) {
  const index = indexSections(load(prefix.slice(1) + '/search.json'))
  const search = query => rankSections(index, query)[0]?.url
  test(`${prefix || '/'} lookup resolves every schema operation from MCP, CLI and HTTP`, () => {
    for (const {name, method, path} of tools) {
      const queries = [name, 'agentctl ' + name.replace('_', ' ').replaceAll('_', '-')]
      if (method !== 'LOCAL') queries.push(method + ' ' + path, method + ' ' + path.slice(3))
      for (const query of queries) assert.equal(search(query), prefix + '/docs/api/#' + name, query)
    }
  })
  test(`${prefix || '/'} search accepts concrete paths, positional arguments and modes`, () => {
    for (const [query, name] of [
      ['GET /v1/apps/shop/catalog/plan?releaseVersion=v2', 'release_plan'],
      ['get /whoami', 'identity_get'],
      ['POST /v1/runs/run-example/decisions', 'run_decide'],
      ['GET /v1/runs/R/context', 'run_context'],
      ['GET /v1/runs/run-abcdef/revisions/7', 'run_revision'],
      ['agentctl  identity get', 'identity_get'],
      ['agentctl app adopt shop/shipping --mode preview', 'app_adopt'],
      ['agentctl app reconcile-template shop/shipping --mode preview', 'app_reconcile_template'],
      ['agentctl app repair shop/catalog --mode apply', 'app_repair'],
      ['agentctl agent inbox --view actionable', 'agent_inbox'],
      ['agentctl run context R', 'run_context']
    ]) assert.equal(search(query), prefix + '/docs/api/#' + name, query)
  })
  test(`${prefix || '/'} guide and section matches lead to the localized page`, () => {
    const probe = prefix ? '审核-exec-启动探针' : 'review-an-exec-startup-probe'
    assert.equal(search('agentctl exec-probe-digest -f my-probe.json'), prefix + '/docs/onboarding/#' + probe)
    const checks = prefix ? [
      ['API 参考', 'api/'], ['MCP 接入', 'api/#mcp-接入'], ['接口速查', 'api/#接口速查'],
      ['从外部核对并决策', 'quickstart/#从外部核对并决策']
    ] : [
      ['API reference', 'api/'], ['MCP integration', 'api/#mcp-integration'],
      ['Operation lookup', 'api/#operation-lookup'], ['Verify externally and decide', 'quickstart/#verify-externally-and-decide']
    ]
    for (const [query, path] of checks) assert.equal(search(query), prefix + '/docs/' + path, query)
  })
}
