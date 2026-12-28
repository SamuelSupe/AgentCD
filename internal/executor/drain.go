package executor

import (
	"context"
	"time"

	v "agentcd/api/v1alpha1"
)

func (k *Kubernetes) routeReadyNow(ctx context.Context, t *Task) (bool, error) {
	c := t.DrainRoute
	if c == nil {
		return true, nil
	}
	o, err := k.get(ctx, t.Target, c.Resource)
	if err != nil {
		return false, err
	}
	if string(o.GetUID()) != c.UID || o.GetDeletionTimestamp() != nil {
		return false, drift(c.Resource, "serving route was replaced")
	}
	if err := compare(o, c.Container, c.After); err != nil {
		return false, err
	}
	switch c.Resource.Kind {
	case "HTTPRoute":
		if !routeAccepted(o) {
			return false, nil
		}
		err = k.checkRouting(ctx, t, c)
	case "Service":
		err = k.readyService(ctx, t.Target, o, max(1, t.Action.MinReady))
	default:
		return false, drift(c.Resource, "unexpected routing resource")
	}
	if f, ok := err.(*v.Error); ok && (f.Code == "BACKENDS_CONVERGING" || f.Code == "INSUFFICIENT_BACKENDS" || f.Code == "GATEWAY_NOT_READY") {
		return false, nil
	}
	return err == nil, err
}

func (k *Kubernetes) drain(ctx context.Context, t *Task) {
	// Only a continuous period of verified routing counts. Restart the
	// grace period on failover. No claim is made about live connections.
	var since time.Time
	wait := time.Duration(t.Action.Seconds) * time.Second
	for {
		ready, err := k.routeReadyNow(ctx, t)
		if err != nil {
			Fail(&t.Op, err)
			return
		}
		now := time.Now().UTC()
		if !ready {
			since = time.Time{}
		} else if since.IsZero() {
			since = now
		} else if now.Sub(since) >= wait {
			Succeed(&t.Op, M{"track": t.Action.Track, "seconds": t.Action.Seconds, "method": "gracePeriod", "verifiedRoute": t.DrainRoute != nil, "windowStart": since.Format(time.RFC3339Nano), "windowEnd": now.Format(time.RFC3339Nano)})
			return
		}
		if !until(ctx, 250*time.Millisecond) {
			Fail(&t.Op, ctx.Err())
			return
		}
	}
}
