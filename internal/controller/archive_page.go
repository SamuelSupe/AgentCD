package controller

import (
	"context"
	"errors"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

const pageEntries = 64

func pageName(p v.Archive) string { return p.Kind + "-" + v.Digest(p)[:48] }

// Pages are written before the target CAS. An unreferenced page must never
// be used as proof of a registration, an event, or a successful transition.
func (e *Engine) seal(ctx context.Context, p v.Archive) (string, error) {
	name := pageName(p)
	rec, err := store.Ensure(ctx, e.DB, store.Archives, name, p)
	if err != nil {
		return "", err
	}
	var stored v.Archive
	if rec.Decode(&stored, nil) != nil || v.Digest(stored) != v.Digest(p) {
		return "", errors.New("archive write verification failed")
	}
	return name, nil
}
func (e *Engine) page(ctx context.Context, t v.Target, kind, name string) (v.Archive, error) {
	var page v.Archive
	row, err := e.DB.Get(ctx, store.Archives, name)
	if err != nil {
		return page, err
	}
	if row.Decode(&page, nil) != nil || pageName(page) != name || page.Kind != kind || page.Target != t {
		return v.Archive{}, errors.New("archive page integrity mismatch")
	}
	return page, nil
}
