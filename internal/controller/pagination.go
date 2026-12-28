package controller

import (
	"slices"
	"strings"
)

// A store walk can return records in any order. Keep the first limit+1
// eligible keys, using the extra row only to detect a following page.
// Callers supply a unique sort key and filter for access before insertion.
type orderedPage[T any] struct {
	after string
	limit int
	key   func(T) string
	items []T
}

func newOrderedPage[T any](after string, limit int, key func(T) string) orderedPage[T] {
	return orderedPage[T]{after: after, limit: limit, key: key, items: []T{}}
}

// When the key is already known, skip decoding rows outside the window.
func (p *orderedPage[T]) accepts(key string) bool {
	return key > p.after && (len(p.items) <= p.limit || key < p.key(p.items[p.limit]))
}

func (p *orderedPage[T]) add(item T) {
	key := p.key(item)
	if !p.accepts(key) {
		return
	}
	if len(p.items) > p.limit {
		p.items = p.items[:p.limit]
	}
	i, _ := slices.BinarySearchFunc(p.items, key, func(x T, k string) int { return strings.Compare(p.key(x), k) })
	p.items = slices.Insert(p.items, i, item)
}

func (p *orderedPage[T]) result() ([]T, string) {
	if len(p.items) <= p.limit {
		return p.items, ""
	}
	return p.items[:p.limit], p.key(p.items[p.limit-1])
}
