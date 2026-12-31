package executor

import (
	"cmp"
	"context"
	"slices"
	"time"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EnvironmentRetentions checks live dependencies, including controllers that
// were never declared in the application. Only a reviewed deletion can exempt
// a Deployment and its controller-owned descendants from the config scan.
func (k *Kubernetes) EnvironmentRetentions(ctx context.Context, t v.Target, items []v.EnvironmentResource) (map[v.Resource]bool, error) {
	deployments, keep := map[string]string{}, map[v.Resource]bool{}
	var configs []v.Resource
	for _, item := range items {
		if item.Operation != "delete" {
			continue
		}
		switch item.Resource.Kind {
		case "Deployment":
			deployments[item.Resource.Name] = item.UID
		case "ConfigMap":
			configs = append(configs, item.Resource)
		}
	}
	if len(deployments) != 0 {
		err := c.Try(func() {
			// An adopted Service survives uninstall. Its selector may still
			// point at the AgentCD-created slot after a promotion.
			for _, item := range items {
				if item.Operation != "retain" || item.Resource.Kind != "Service" {
					continue
				}
				svc := k.getOpt(ctx, t, item.Resource)
				if svc == nil {
					continue
				}
				selector := mapAt(svc, "spec", "selector")
				for name := range deployments {
					dep := k.getOpt(ctx, t, res("Deployment", name))
					if dep != nil && matchesSelector(selector, mapAt(dep, "spec", "template", "metadata", "labels")) {
						c.Check(v.Err(409, "SERVICE_ACTIVE", "retained Service/%s selects Deployment/%s; restore the original backend or detach", svc.GetName(), name))
					}
				}
			}
			k.walkScalers(ctx, t, false, func(kind string, scaler *obj) {
				ref := mapAt(scaler, "spec", "scaleTargetRef")
				name := at[string](ref, "name")
				if _, deleting := deployments[name]; deleting && c.OneOf(at[string](ref, "kind"), "", "Deployment") {
					c.Check(v.Err(409, "AUTOSCALER_ACTIVE", "%s/%s still targets Deployment/%s", kind, scaler.GetName(), name))
				}
			})
		})
		if apierrors.IsForbidden(err) {
			return nil, v.Err(403, "FORBIDDEN", "uninstall requires inspecting retained Services, Deployments and autoscalers. Check the workload and agentcd-environment-inspection RoleBindings")
		}
		if err != nil {
			return nil, err
		}
	}
	if len(configs) == 0 {
		return keep, nil
	}
	sets := map[string]bool{}
	users, err := k.configUsersExcept(ctx, t, func(o *obj) bool {
		switch o.GetKind() {
		case "Deployment":
			return uid(o) != "" && deployments[o.GetName()] == uid(o)
		case "ReplicaSet":
			ref := ownerRef(o, "Deployment")
			if len(o.GetOwnerReferences()) == 1 && ref.UID != "" && deployments[ref.Name] == string(ref.UID) && uid(o) != "" {
				sets[uid(o)] = true
				return true
			}
		case "Pod":
			return len(o.GetOwnerReferences()) == 1 && sets[owner(o, "ReplicaSet")]
		}
		return false
	})
	if apierrors.IsForbidden(err) {
		return nil, v.Err(403, "FORBIDDEN", "uninstall requires checking ConfigMap users. Check the agentcd-config-retention RoleBinding")
	}
	if err != nil {
		return nil, err
	}
	for _, r := range configs {
		if users[r.Name] {
			keep[r] = true
		}
	}
	return keep, nil
}

func envObjectDigest(o *obj) string {
	return v.Digest([]any{o.GetUID(), o.GetLabels(), o.GetAnnotations(), o.Object["spec"], o.Object["data"]})
}

func (k *Kubernetes) waitEnvironmentExit(ctx context.Context, t v.Target, item v.EnvironmentResource, live *obj) error {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	for {
		if live != nil {
			finalizers := live.GetFinalizers()
			if !del(live) || uid(live) != item.UID || len(live.GetOwnerReferences()) != 0 ||
				len(finalizers) != 0 && !slices.Equal(finalizers, []string{metav1.FinalizerDeleteDependents}) ||
				item.LiveDigest == "" || envObjectDigest(live) != item.LiveDigest {
				return drift(item.Resource, "object changed during uninstall")
			}
			if !until(ctx, cmp.Or(k.PollInterval, 200*time.Millisecond)) {
				return ctx.Err()
			}
		}
		var err error
		live, err = k.client(t, item.Resource.Kind).Get(ctx, item.Resource.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// EnvironmentObject performs the same preflight for previews and deletion.
// Compare the reviewed spec, labels and annotations, ignoring status churn.
func (k *Kubernetes) EnvironmentObject(ctx context.Context, t v.Target, item v.EnvironmentResource, remove bool) (digest string, err error) {
	defer c.Catch(&err)
	r := item.Resource
	c.Ensure(c.OneOf(r.Kind, "Deployment", "Service", "ConfigMap", "Ingress", "HTTPRoute"), drift(r, "not eligible for uninstall"))
	o := k.getOpt(ctx, t, r)
	if o == nil {
		return "", nil
	}
	rec, state, ok := k.bindingOf(ctx, t, r)
	finalizers := o.GetFinalizers()
	deletingOK := del(o) && item.LiveDigest != "" && (len(finalizers) == 0 || slices.Equal(finalizers, []string{metav1.FinalizerDeleteDependents}))
	c.Ensure(ok && rec.UID == item.BindingUID && v.Digest(state) == item.BindingDigest &&
		state.Created && state.UID == item.UID && state.UID != "" && state.UID == uid(o) &&
		o.GetResourceVersion() != "" && (!del(o) && len(finalizers) == 0 || deletingOK) &&
		o.GetLabels()[appLabel] == t.App && token(o) != "" &&
		len(o.GetOwnerReferences()) == 0, drift(r, "ownership changed or deletion is unsafe"))
	if r.Kind == "ConfigMap" {
		c.Ensure(state.Config != nil && state.Config.Digest == configProofDigest(o) &&
			state.Config.Marker == token(o) && o.Object["immutable"] == true, drift(r, "configuration changed"))
	}
	digest = envObjectDigest(o)
	if del(o) {
		if digest != item.LiveDigest {
			return "", v.Err(409, "PREVIEW_STALE", "%s changed during uninstall", r)
		}
		if !remove {
			return digest, nil
		}
		c.Check(k.waitEnvironmentExit(ctx, t, item, o))
		return digest, nil
	}
	opts := metav1.DeleteOptions{
		PropagationPolicy: new(metav1.DeletePropagationForeground),
		Preconditions:     &metav1.Preconditions{UID: new(o.GetUID()), ResourceVersion: new(o.GetResourceVersion())},
	}
	if !remove {
		opts.DryRun = []string{metav1.DryRunAll}
	} else if digest != item.LiveDigest {
		return "", v.Err(409, "PREVIEW_STALE", "%s changed since preview", r)
	}
	err = k.client(t, r.Kind).Delete(ctx, r.Name, opts)
	if apierrors.IsForbidden(err) {
		return "", v.Err(403, "FORBIDDEN", "workload role does not permit removing %s", r)
	}
	if apierrors.IsConflict(err) {
		return "", v.Err(409, "PREVIEW_STALE", "%s changed during uninstall", r)
	}
	c.Ensure(err == nil || apierrors.IsNotFound(err), err)
	if remove && err == nil {
		c.Check(k.waitEnvironmentExit(ctx, t, item, nil))
	}
	return digest, nil
}
