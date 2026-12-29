export function normalize(value) {
  return value.trim().toLowerCase().replace(/\s+/g, ' ')
}

// Let readers paste an OpenAPI path or use the concrete examples in the guide.
export function pathTemplate(path) {
  return path.split('?')[0]
    .replace(/^(\/v1\/(?:apps|targets))\/[^/]+\/[^/]+/, '$1/{namespace}/{app}')
    .replace(/^\/v1\/runs\/[^/]+(?=\/|$)/, '/v1/runs/{runId}')
    .replace(/\/revisions\/[^/]+$/, '/revisions/{revision}')
    .replace(/^\/v1\/requests\/[^/]+$/, '/v1/requests/{requestId}')
}

export function searchPhrase(value) {
  const phrase = normalize(value)
  const request = phrase.match(/^(?:(get|post)\s+)?(\/\S+)$/)
  if (request) {
    const [, method, route] = request
    const template = pathTemplate(route.startsWith('/v1/') ? route : '/v1' + route)
    return normalize((method || '') + ' ' + template)
  }
  // Positional examples and flags are caller-specific. Search the command itself.
  return phrase.match(/^agentctl (?:exec-probe-digest|[a-z]+ [a-z]+(?:-[a-z]+)*)(?= |$)/)?.[0] ?? phrase
}

export function searchable(value) {
  const text = normalize(value)
  const route = value.match(/\b(GET|POST|PATCH) (\/v1\/\S+)/i)
  if (!route) return text
  const [, method, path] = route
  const template = pathTemplate(path)
  return normalize(`${text} ${method} ${path.slice(3)} ${method} ${template} ${method} ${template.slice(3)}`)
}

export function includesAll(text, terms) {
  return terms.every(term => text.includes(term))
}

export function rankSections(sections, query) {
  const phrase = searchPhrase(query)
  const terms = phrase.split(' ')
  const score = item => {
    const { page, heading, body } = item.keys
    if (!includesAll(item.keys.all, terms)) return 0
    if (heading === phrase || page === phrase && item.title === item.heading) return 100
    if (heading.includes(phrase)) return 60
    if (item.kind === 'operation') {
      // Prefer a full command or route to a substring of a longer one.
      if ((' ' + body + ' ').includes(' ' + phrase + ' ')) return 80
      return body.includes(phrase) ? 20 : 4
    }
    const phraseScore = body.includes(phrase) ? 12 : 0
    const titleScore = terms.reduce((sum, term) =>
      sum + (heading.includes(term) ? 10 : page.includes(term) ? 5 : 0), 0)
    return 1 + titleScore + phraseScore
  }
  return sections.map(item => ({ item, score: score(item) }))
    .filter(hit => hit.score > 0)
    .sort((a, b) => b.score - a.score)
    .map(hit => hit.item)
}

export function indexSections(sections) {
  return sections.map(item => {
    const heading = normalize(item.heading)
    const page = normalize(item.page)
    const body = item.kind === 'operation' ? searchable(item.text) : normalize(item.text)
    return { ...item, keys: { heading, page, body, all: [page, heading, body].join(' ') } }
  })
}
