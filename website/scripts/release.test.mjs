import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { canInject, operationPath, release, scenarios } from '../assets/release.js'

const zh = text => text
const en = (_, text) => text
const normal = release('normal', en).events

test('Every gate is visible before the agent samples, refreshes and authorizes it', () => {
  assert.equal(normal.at(-1).outcome, 'Promoted')
  for (const weight of [25, 50, 100]) {
    const at = normal.findIndex(event => event.gate === 'review' + weight)
    const decision = normal.findIndex(event => event.share === weight && event.code === 'run_decide · continue')
    const gate = normal.slice(at, decision)
    assert.ok(at > 0 && decision > at)
    assert.equal(gate[0].code, 'run_context')
    assert.ok(gate.every(event => event.share === weight))
    assert.deepEqual(gate.map(({from, to}) => [from, to]), [
      ['cd', 'agent'], ['agent', 'metrics'], ['metrics', 'agent'], ['agent', 'cd'], ['cd', 'agent']
    ])
    assert.equal(gate.at(-1).code, 'run_context')
    assert.equal(gate.at(-1).sample.version, 'v2')
    assert.ok(gate.at(-1).sample.acceptance >= 98)
  }
  const verified = normal.findIndex(event => event.code === 'stableVerified=true')
  assert.ok(verified > normal.findIndex(event => event.outcome === 'Promoted'))
  assert.equal(normal.at(-1).from, 'metrics')
})

test('Traffic reaches ready Pods through preview before the live Service and route switch', () => {
  const staged = normal.find(event => event.cluster.green === 'v2')
  assert.equal(staged.cluster.ready, 0)
  assert.equal(staged.share, 0)
  const ready = normal.find(event => event.cluster.preview === 'green')
  assert.equal(ready.cluster.ready, 2)
  assert.equal(ready.share, 0)
  const stages = normal.filter(event => event.code === 'run_decide · continue')
  assert.deepEqual(stages.map(event => event.cluster.previewWeight), [25, 50, 100])
  for (const { cluster } of stages) {
    assert.equal(cluster.live, 'blue')
    assert.equal(cluster.preview, 'green')
    assert.equal(cluster.ready, 2)
  }
  const cutover = normal.find(event => event.cluster.live === 'green')
  assert.ok(normal.indexOf(cutover) > normal.indexOf(stages.at(-1)))
  assert.equal(cutover.cluster.previewWeight, 100)
  const final = normal.at(-1)
  assert.equal(final.cluster.live, 'green')
  assert.equal(final.cluster.previewWeight, 0)
  assert.equal(final.share, 100)
})

function checkClusterRestored(events) {
  const drain = events.find(event => event.cluster.previewWeight === 0 && event.cluster.preview === 'green' && events.slice(0, events.indexOf(event)).some(e => e.share > 0))
  assert.equal(drain.cluster.previewWeight, 0)
  assert.equal(drain.cluster.live, 'blue')
  assert.equal(drain.cluster.preview, 'green')
  assert.equal(drain.cluster.ready, 2)
  assert.equal(drain.share, 0)
  // Reused slots return to the previous image. Newly created resources
  // disappear. In both cases the immutable versioned config survives.
  assert.deepEqual(events.at(-1).cluster, { ...events[0].cluster, configured: true })
}

test('The agent rechecks a missed goal at the same weight and explicitly rejects v5', () => {
  const { events } = release('business', en)
  const reports = events.filter(event => event.from === 'metrics' && event.gate)
  assert.deepEqual(reports.map(event => [event.share, event.sample.acceptance]), [[25, 93.5], [25, 93.5]])
  const rollback = events.findIndex(event => event.code === 'release_rollback')
  assert.ok(rollback > events.indexOf(reports.at(-1)))
  assert.equal(events[rollback].from, 'agent')
  assert.equal(events.at(-1).outcome, 'Restored')
  assert.equal(events.at(-1).sample.version, 'v4')
  checkClusterRestored(events)
})

test('The decision deadline triggers restoration when the agent disconnects', () => {
  const { events } = release('timeout', en)
  const timeout = events.findIndex(event => event.code === 'DECISION_TIMEOUT')
  assert.equal(events[timeout - 1].gate, 'review25')
  assert.equal(events[timeout].from, 'cd')
  assert.equal(events[timeout].sample, null)
  assert.equal(events.at(-1).outcome, 'Restored')
  checkClusterRestored(events)
})

test('An error can be injected at each open gate and is evaluated by the agent', () => {
  const tested = new Set()
  for (const [index, event] of normal.entries()) {
    if (!canInject('normal', event)) continue
    tested.add(event.share)
    const { events } = release('normal', en, index)
    assert.deepEqual(events.slice(0, index + 1), normal.slice(0, index + 1))
    const spike = events.find(e => e.from === 'metrics' && e.sample.rate > 2)
    const rollback = events.find(e => e.code === 'release_rollback')
    assert.equal(spike.to, 'agent')
    assert.equal(rollback.from, 'agent')
    assert.equal(rollback.share, event.share)
    assert.ok(events.indexOf(rollback) > events.indexOf(spike))
    assert.equal(events.at(-1).outcome, 'Restored')
    checkClusterRestored(events)
  }
  assert.deepEqual([...tested], [25, 50, 100])
})

test('Drift repair restores capacity before routing traffic and acknowledges after verification', () => {
  const { events } = release('drift', en)
  const at = code => events.findIndex(event => event.code === code)
  const drift = at('application.drift')
  const approval = at('app_repair · apply')
  const sequence = ['event_subscribe', 'agent_inbox', 'application.drift', 'app_inspect · diagnosis', 'app_repair · preview', 'app_repair · apply', 'application.repaired', 'inbox_ack']
  let previous = -1
  for (const code of sequence) {
    assert.ok(at(code) > previous, code)
    previous = at(code)
  }
  assert.equal(events[drift].cluster.desired, 1)
  assert.equal(events[drift].share, 0)
  assert.ok(events.slice(drift, approval + 1).every(event => event.cluster === events[drift].cluster))
  const starting = events.find(event => event.cluster.desired === 2 && event.cluster.ready === 1)
  assert.equal(starting.cluster.live, 'blue')
  assert.equal(starting.share, 0)
  const restored = events.findIndex((event, i) => i > drift && event.share > 0)
  assert.equal(events[restored - 1].cluster.ready, 2)
  assert.equal(events[restored].cluster.live, 'green')
  assert.deepEqual(events.at(-1).cluster, events[0].cluster)
  assert.ok(events.slice(at('application.repaired'), at('inbox_ack')).some(event => event.code === 'app_repair · preview'))
  assert.equal(events.at(-1).outcome, 'Repaired')
})

test('The offer stays with A until B accepts and reviews the same gate before advancing', () => {
  const { events } = release('handoff', en)
  const stages = events.filter(event => event.milestone)
  assert.deepEqual(stages.map(event => event.milestone), ['claim', 'offer', 'accept', 'resume', 'verify'])
  const changes = events.filter(event => event.code.startsWith('run_coordinate'))
  assert.deepEqual(changes.map(({ from, code, assignment }) =>
    [from, code.split(' · ')[1], assignment.epoch, assignment.owner, assignment.offeredTo]), [
    ['agentA', 'claim', 2, null, null], ['cd', 'claim', 3, 'agentA', null],
    ['agentA', 'offer', 3, 'agentA', null], ['cd', 'offer', 4, 'agentA', 'agentB'],
    ['agentB', 'accept', 4, 'agentA', 'agentB'], ['cd', 'accept', 5, 'agentB', null]
  ])
  const [, offer, accept, resume, verify] = stages
  const decisions = events.filter(event => event.code === 'run_decide · continue')
  assert.deepEqual(decisions.map(({ from, share }) => [from, share]), [['agentB', 25], ['agentB', 50], ['agentB', 100]])
  const beforeDecision = events.slice(events.indexOf(offer) + 1, events.indexOf(decisions[0]))
  assert.deepEqual(beforeDecision.map(({ from, to, code }) => [from, to, code]), [
    ['agentB', 'cd', 'run_context'], ['cd', 'agentB', 'run_context'],
    ['agentB', 'cd', 'run_coordinate · accept'], ['cd', 'agentB', 'run_coordinate · accept'],
    ['agentB', 'cd', 'run_context'], ['cd', 'agentB', 'run_context'],
    ['agentB', 'metrics', 'Query'], ['metrics', 'agentB', 'External report'],
    ['agentB', 'cd', 'run_context'], ['cd', 'agentB', 'run_context']
  ])
  assert.equal(accept, beforeDecision[3])
  assert.equal(events[events.indexOf(decisions[0]) + 1], resume)
  assert.equal(resume.share, 50)
  for (const event of events.slice(0, events.indexOf(resume))) {
    assert.equal(event.share, 25)
    assert.equal(event.cluster, events[0].cluster)
  }
  assert.ok(events.slice(0, events.indexOf(accept) + 1).every(event => !event.sample))
  assert.equal(decisions[0].sample.version, 'v2')
  assert.equal(verify, events.at(-1))
  assert.equal(verify.to, 'agentB')
  assert.equal(verify.outcome, 'Promoted')
  assert.deepEqual(verify.cluster, normal.at(-1).cluster)
})

test('Language changes keep the same actors, traffic, evidence and tool links', () => {
  const operations = prefix => new Set(JSON.parse(readFileSync('dist/' + prefix + 'search.json', 'utf8'))
    .filter(item => item.kind === 'operation').map(item => item.url))
  const cn = operations('zh/')
  const us = operations('')
  const timeline = events => events.map(({ message, phase, ...state }) => state)
  for (const scenario of scenarios) {
    const first = release(scenario, zh)
    const second = release(scenario, en)
    assert.deepEqual(timeline(first.events), timeline(second.events))
    for (const { from, to, code, message, phase } of second.events) {
      if (from === 'metrics' || to === 'metrics') {
        assert.ok((from === 'metrics' ? to : from).startsWith('agent'))
      } else assert.ok((from === 'cd') !== (to === 'cd'))
      assert.doesNotMatch(message + phase, /\p{Script=Han}/u)
      const path = operationPath(code)
      if (path || (from.startsWith('agent') && to === 'cd')) {
        assert.ok(cn.has('/zh' + path), code)
        assert.ok(us.has(path), code)
      }
    }
    assert.ok(second.events.some(event => event.code === 'app_inspect · live'))
  }
})
